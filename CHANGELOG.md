# Changelog

## 0.1.2

- Transfer whole buffers for built-in Worker `compress()` and `decompress()` calls instead of streaming through transferred Web Streams.
- Extend Zstd one-shot buffer processing up to 1 MiB.
- Refresh performance benchmarks and documentation.
- Run CI on pushes to `dev` and publish the npm tarball tested across all three browsers.

## 0.1.1

- Limit Zstd output preallocation when a frame advertises an invalid size.
- Simplify buffer handling and remove duplicate error listeners for pooled Workers.

## 0.1.0

- Zstandard buffer and Web Streams APIs for browsers, Web Workers, and Node.js 24+.
- Native gzip, deflate, and raw deflate through the same asynchronous API.
- A reusable synchronous Zstd codec and optional dedicated or pooled Worker execution.
- Cancellation, byte limits, and Zstd support for dictionaries, checksums, and frame content size.
