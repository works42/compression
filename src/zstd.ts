import {
  snapshot,
  viewOf,
  type BinaryInput,
  type Operation,
  type ParsedOptions,
} from './options.js'
import { yieldToHost } from './flow.js'
import { loadZstdModule, type ZstdModule } from './zstd-module.js'
import { ZstdProcessor, compressionLevel, includeContentSize } from './zstd-processor.js'
import { BufferOutput } from './buffer-output.js'

// Keep synchronous work bounded, including expansion of frames without a size.
const maxBufferBytes = 1024 * 1024

function bufferOutput(
  module: ZstdModule,
  operation: Operation,
  input: Uint8Array<ArrayBufferLike>,
  options: ParsedOptions,
) {
  let knownSize: number | undefined
  if (operation === 'decompress') {
    const prefix = input.subarray(0, 18)
    const pointer = module._codec_buffer_input()
    module.HEAPU8.set(prefix, pointer)
    const size = module._codec_frame_content_size(pointer, prefix.byteLength)
    if (
      Number.isSafeInteger(size) &&
      size >= 1024 * 1024 &&
      size <= Math.min(options.maxOutputBytes, 256 * 1024 * 1024)
    ) {
      knownSize = size
    }
  }
  return new BufferOutput(options.maxOutputBytes, knownSize)
}

/** One bounded synchronous call. Larger/complex frames use the processor below. */
function boundedBuffer(
  module: ZstdModule,
  operation: Operation,
  input: Uint8Array<ArrayBufferLike>,
  options: ParsedOptions,
): Uint8Array<ArrayBuffer> | undefined {
  const length = input.byteLength
  const level = options.level ?? 3
  const compress = operation === 'compress'
  const staticBytes = module._codec_buffer_capacity()
  if (length > staticBytes) {
    // Keep expensive compression settings on the cooperative incremental path.
    if (compress) {
      if (length > maxBufferBytes || level > 3 || options.dictionary?.length) return
    } else if (length > module._codec_buffer_bound(maxBufferBytes)) {
      return
    }
  }
  let source = module._codec_buffer_input()
  let output = module._codec_buffer_output()
  let dictionary = 0
  let temporaryInput = 0
  let temporaryOutput = 0
  try {
    // Keep the small static scratch area. Allocate extra space only for this call.
    if (length > staticBytes) {
      temporaryInput = module._malloc(length)
      if (!temporaryInput) return
      source = temporaryInput
    }
    module.HEAPU8.set(input, source)
    let capacity: number
    if (compress) {
      capacity = module._codec_buffer_bound(length)
    } else {
      const size = module._codec_buffer_size(source, length, options.maxWindowLog ?? 27)
      if (size === -2 || size > maxBufferBytes) return
      if (size >= 0 && size > options.maxOutputBytes) {
        throw new RangeError('Output exceeds maxOutputBytes')
      }
      // A very small unknown-size frame can still expand arbitrarily. Fall back
      // to streaming on overflow instead of reserving a large buffer up front.
      const estimate = Math.min(maxBufferBytes, Math.max(staticBytes, length * 16))
      capacity = Math.min(size < 0 ? estimate : size, options.maxOutputBytes)
    }
    if (compress ? length > staticBytes : capacity > staticBytes) {
      temporaryOutput = module._malloc(capacity)
      if (!temporaryOutput) return
      output = temporaryOutput
    }
    const dictionarySize = options.dictionary?.byteLength ?? 0
    if (dictionarySize) {
      dictionary = module._malloc(dictionarySize)
      if (!dictionary) {
        throw new Error('Zstd dictionary allocation failed')
      }
      module.HEAPU8.set(options.dictionary!, dictionary)
    }
    const size =
      operation === 'compress'
        ? module._codec_buffer_compress(
            output,
            capacity,
            source,
            input.byteLength,
            level,
            Number(options.checksum ?? true),
            Number(includeContentSize(options, input.byteLength)),
            dictionary,
            dictionarySize,
          )
        : module._codec_buffer_decompress(
            output,
            capacity,
            source,
            input.byteLength,
            dictionary,
            dictionarySize,
          )
    // An unknown-size frame may expand beyond the bounded output buffer.
    if (size === -2) return
    if (size < 0) {
      throw new Error(module.UTF8ToString(module._codec_error()))
    }
    if (size > options.maxOutputBytes) {
      throw new RangeError('Output exceeds maxOutputBytes')
    }
    return module.HEAPU8.slice(output, output + size)
  } finally {
    if (dictionary) module._free(dictionary)
    if (temporaryOutput) module._free(temporaryOutput)
    if (temporaryInput) module._free(temporaryInput)
  }
}

/** Own asynchronous inputs immediately, and attempt the bounded kernel once. */
export function runZstdBuffer(
  operation: Operation,
  input: Uint8Array<ArrayBufferLike>,
  options: ParsedOptions,
  transferInput: boolean,
): Promise<Uint8Array<ArrayBuffer>> {
  try {
    const transferred = transferInput ? snapshot(input, true) : undefined
    const source = transferred ?? input
    const module = loadZstdModule(options)
    if (!(module instanceof Promise)) {
      if (operation === 'compress') {
        compressionLevel(module, options)
      }
      // Allocation can grow/detach an input that aliases this module's heap.
      const fast =
        source.buffer === module.HEAPU8.buffer
          ? undefined
          : boundedBuffer(module, operation, source, options)
      if (fast !== undefined) {
        return options.signal
          ? Promise.resolve().then(() => {
              options.signal!.throwIfAborted()
              return fast
            })
          : Promise.resolve(fast)
      }
    }
    return collectZstdBuffer(module, operation, transferred ?? new Uint8Array(source), options)
  } catch (error) {
    return options.signal
      ? Promise.resolve().then(() => {
          options.signal!.throwIfAborted()
          throw error
        })
      : Promise.reject(error)
  }
}

async function collectZstdBuffer(
  loading: ZstdModule | Promise<ZstdModule>,
  operation: Operation,
  input: Uint8Array<ArrayBuffer>,
  options: ParsedOptions,
): Promise<Uint8Array<ArrayBuffer>> {
  const module = await loading
  options.signal?.throwIfAborted()
  // Ready modules already tried the bounded kernel before this handoff.
  if (loading instanceof Promise) {
    if (operation === 'compress') {
      compressionLevel(module, options)
    }
    const fast = boundedBuffer(module, operation, input, options)
    if (fast !== undefined) {
      return fast
    }
  }
  const output = bufferOutput(module, operation, input, options)
  const processor = new ZstdProcessor(
    module,
    operation,
    options,
    operation === 'compress' ? input.byteLength : undefined,
    true,
    false,
  )
  let sliceStarted = performance.now()
  try {
    for (const outputs of [
      processor.process(input, false),
      processor.process(new Uint8Array(), true),
    ]) {
      for (const chunk of outputs) {
        if (chunk) {
          output.append(chunk)
        }
        if (performance.now() - sliceStarted >= 5) {
          await yieldToHost()
          sliceStarted = performance.now()
        }
      }
    }
    options.signal?.throwIfAborted()
    return output.finish()
  } finally {
    output.clear()
    processor.close()
  }
}

export async function prepareZstdBuffers(compression: ParsedOptions, decompression: ParsedOptions) {
  const module = await loadZstdModule(compression)
  compression.signal?.throwIfAborted()
  compression.level = compressionLevel(module, compression)
  return {
    compress: (input: BinaryInput) => runSyncZstdBuffer(module, 'compress', input, compression),
    decompress: (input: BinaryInput) =>
      runSyncZstdBuffer(module, 'decompress', input, decompression),
  }
}

/** Caller has initialized the module and validated the level. */
export function runSyncZstdBuffer(
  module: ZstdModule,
  operation: Operation,
  input: BinaryInput,
  options: ParsedOptions,
): Uint8Array<ArrayBuffer> {
  options.signal?.throwIfAborted()
  const supplied = viewOf(input)
  // WASM allocation can grow/detach its old heap, including caller views.
  const view = supplied.buffer === module.HEAPU8.buffer ? new Uint8Array(supplied) : supplied
  if (view.byteLength > options.maxInputBytes) {
    throw new RangeError('Input exceeds maxInputBytes')
  }
  if (
    operation === 'compress' &&
    typeof options.contentSize === 'number' &&
    options.contentSize !== view.byteLength
  ) {
    throw new RangeError('Input length does not match contentSize')
  }
  const fast = boundedBuffer(module, operation, view, options)
  if (fast !== undefined) {
    return fast
  }
  const output = bufferOutput(module, operation, view, options)
  const processor = new ZstdProcessor(
    module,
    operation,
    options,
    operation === 'compress' ? view.byteLength : undefined,
    true,
    false,
  )
  try {
    for (const outputs of [
      processor.process(view, false),
      processor.process(new Uint8Array(), true),
    ]) {
      for (const chunk of outputs) {
        if (!chunk) {
          continue
        }
        output.append(chunk)
      }
    }
    return output.finish()
  } finally {
    output.clear()
    processor.close()
  }
}
