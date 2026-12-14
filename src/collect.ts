import { joinChunks, type ByteStream } from './options.js'

/** Collect an already-owned input through a managed stream pair. */
export async function collect(
  pair: ByteStream,
  input: Uint8Array<ArrayBuffer>,
): Promise<Uint8Array<ArrayBuffer>> {
  const reader = pair.readable.getReader()
  const writer = pair.writable.getWriter()
  // Feed bounded slices even when the caller supplies one very large buffer.
  const writing = (async () => {
    try {
      for (let offset = 0; offset < input.byteLength; offset += 65536) {
        await writer.write(input.subarray(offset, offset + 65536))
      }
      await writer.close()
    } catch (error) {
      await reader.cancel(error).catch(() => {})
      throw error
    } finally {
      writer.releaseLock()
    }
  })()
  void writing.catch(() => {})
  const chunks: Uint8Array<ArrayBuffer>[] = []
  let size = 0
  try {
    for (;;) {
      const { value, done } = await reader.read()
      if (done) {
        break
      }
      chunks.push(value)
      size += value.byteLength
    }
    await writing
    return joinChunks(chunks, size)
  } catch (error) {
    await Promise.allSettled([reader.cancel(error), writer.abort(error), writing])
    throw error
  } finally {
    reader.releaseLock()
  }
}
