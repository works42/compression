import { joinChunks } from './options.js'

/** Copy borrowed codec bytes before another step or yield. */
export class BufferOutput {
  private target?: Uint8Array<ArrayBuffer>
  private chunks: Uint8Array<ArrayBuffer>[] = []
  private size = 0
  constructor(
    private limit: number,
    private knownSize?: number,
  ) {}

  append(chunk: Uint8Array<ArrayBuffer>) {
    if (!chunk.byteLength) {
      return
    }
    const size = this.size + chunk.byteLength
    if (!Number.isSafeInteger(size) || size > this.limit) {
      throw new RangeError('Output exceeds maxOutputBytes')
    }
    if (this.knownSize !== undefined && size <= this.knownSize) {
      if (!this.target || size > this.target.length) {
        // Start at 1 MiB and grow with actual output, rather than trusting the
        // full frame size up front. Larger growth steps keep copying bounded.
        const capacity = Math.min(
          this.knownSize,
          Math.max(size, (this.target?.length ?? 65536) * 16),
        )
        const target = new Uint8Array(capacity)
        if (this.target) {
          target.set(this.target.subarray(0, this.size))
        }
        this.target = target
      }
      this.target.set(chunk, this.size)
    } else {
      // Concatenated frames can produce more than the first frame declares.
      if (this.target) {
        this.chunks.push(this.target.subarray(0, this.size))
        this.target = undefined
      }
      this.chunks.push(new Uint8Array(chunk))
    }
    this.size = size
  }

  finish(): Uint8Array<ArrayBuffer> {
    if (this.target) {
      return this.size === this.target.length ? this.target : this.target.slice(0, this.size)
    }
    return joinChunks(this.chunks, this.size)
  }

  clear() {
    this.target = undefined
    this.chunks = []
  }
}
