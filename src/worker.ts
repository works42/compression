import { importRuntime } from './runtime-import.js'
import { collect } from './collect.js'
import { runSyncZstdBuffer } from './zstd.js'
import { loadZstdModule } from './zstd-module.js'
import { compressionLevel } from './zstd-processor.js'
import { createDirectStream } from './direct.js'
import { hasOnlyKeys, isRecord, parseOptions } from './options.js'

function isOwnedBuffer(value: unknown): value is Uint8Array<ArrayBuffer> {
  return value instanceof Uint8Array && value.buffer instanceof ArrayBuffer
}

const scope = globalThis as unknown as {
  postMessage?: (value: unknown, transfer: Transferable[]) => void
  onmessage: (event: MessageEvent) => void
}
async function initialize(data: unknown, post: (value: unknown, transfer: Transferable[]) => void) {
  try {
    if (!isRecord(data) || !hasOnlyKeys(data, 'operation', 'options', 'input')) {
      throw new TypeError('Invalid compression worker request')
    }
    const { operation } = data
    if (operation !== 'compress' && operation !== 'decompress') {
      throw new TypeError('Invalid compression worker operation')
    }
    const { input } = data
    if (input !== undefined && !isOwnedBuffer(input)) {
      throw new TypeError('Invalid compression worker input')
    }
    const options = parseOptions(operation, data.options, input?.byteLength)
    if (options.execution !== 'direct') {
      throw new Error('Nested compression workers are not supported')
    }
    // Buffers use one transfer each way. Only streams need a transferable pair.
    if (input) {
      let result: Uint8Array<ArrayBuffer>
      if (options.format === 'zstd') {
        const module = await loadZstdModule(options)
        if (operation === 'compress') compressionLevel(module, options)
        post('ready', [])
        // The worker exclusively owns this operation. Cancellation terminates it.
        result = runSyncZstdBuffer(module, operation, input, options)
      } else {
        const pair = await createDirectStream(operation, options, { ownedInput: true })
        post('ready', [])
        result = await collect(pair, input)
      }
      const buffer =
        result.byteLength === result.buffer.byteLength &&
        !('resizable' in result.buffer && result.buffer.resizable)
          ? result.buffer
          : result.slice().buffer
      post(buffer, [buffer])
      return
    }
    const pair = await createDirectStream(operation, options, { ownedInput: true })
    try {
      post(pair, [pair.readable, pair.writable])
    } catch (error) {
      await Promise.allSettled([pair.readable.cancel(error), pair.writable.abort(error)])
      throw error
    }
  } catch (error) {
    const failure =
      error instanceof Error || error instanceof DOMException ? error : new Error(String(error))
    post(
      { error: failure.message, name: failure.name, domException: failure instanceof DOMException },
      [],
    )
  }
}

if (scope.postMessage) {
  scope.onmessage = (event) => {
    void initialize(event.data, (value, transfer) => scope.postMessage!(value, transfer))
  }
} else {
  const specifier = 'node:worker_threads'
  void importRuntime(specifier).then(({ parentPort }) => {
    // Keep the port referenced until the caller terminates this worker.
    parentPort.on('message', (data: unknown) => {
      void initialize(data, (value, transfer) => parentPort.postMessage(value, transfer))
    })
  })
}
