//! Keep one idle workspace per direction on each OS thread. Take it out
//! during a job so callbacks can re-enter without sharing a live session.
//! Reset parameters as well as frame state (including after an I/O error):
//! column, metric group and streaming footer limits differ.
use std::{cell::Cell, io};
use zstd::{
    bulk::Compressor,
    zstd_safe::{DCtx, DParameter, ResetDirective, get_error_name},
};

thread_local! {
    static ENCODER: Cell<Option<Compressor<'static>>> = const { Cell::new(None) };
    static DECODER: Cell<Option<DCtx<'static>>> = const { Cell::new(None) };
}

fn error(code: usize) -> io::Error {
    io::Error::other(get_error_name(code))
}

pub(crate) fn encode<T>(
    level: i32,
    job: impl FnOnce(&mut Compressor<'static>) -> io::Result<T>,
) -> io::Result<T> {
    ENCODER.with(|slot| {
        let mut encoder = slot.take().unwrap_or_default();
        encoder
            .context_mut()
            .reset(ResetDirective::SessionAndParameters)
            .map_err(error)?;
        encoder.set_compression_level(level)?;
        let result = job(&mut encoder);
        slot.set(Some(encoder));
        result
    })
}

pub(crate) fn decode<T>(job: impl FnOnce(&mut DCtx<'static>) -> io::Result<T>) -> io::Result<T> {
    DECODER.with(|slot| {
        let mut decoder = slot.take().unwrap_or_default();
        decoder
            .reset(ResetDirective::SessionAndParameters)
            .map_err(error)?;
        let result = job(&mut decoder);
        slot.set(Some(decoder));
        result
    })
}

pub(crate) fn decompress(src: &[u8], dst: &mut Vec<u8>, window: Option<u32>) -> io::Result<()> {
    decode(|decoder| {
        if let Some(log) = window {
            decoder
                .set_parameter(DParameter::WindowLogMax(log))
                .map_err(error)?;
        }
        decoder.decompress(dst, src).map_err(error)?;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn reused_frames_match_fresh_after_interrupted_streams() -> io::Result<()> {
        let data = b"field value 1234 ".repeat(8192);
        for level in [1, 3, -1, 1] {
            // Drop an unfinished streaming footer with sticky parameters.
            encode(3, |encoder| {
                encoder.include_checksum(true)?;
                let mut z = zstd::Encoder::with_context(io::sink(), encoder.context_mut());
                z.window_log(12)?;
                z.write_all(b"unfinished")
            })?;
            let expected = zstd::bulk::compress(&data, level)?;
            let actual = encode(level, |encoder| encoder.compress(&data))?;
            assert_eq!(actual, expected);

            let mut out = Vec::with_capacity(data.len());
            let bad = &actual[..actual.len() - 1];
            let err = decompress(bad, &mut out, Some(20)).unwrap_err();
            let fresh = zstd::bulk::decompress(bad, data.len()).unwrap_err();
            assert_eq!(
                (err.kind(), err.to_string()),
                (fresh.kind(), fresh.to_string())
            );
            decompress(&actual, &mut out, None)?;
            assert_eq!(out, data);

            // A small window must reject this frame, but only for that job.
            let stream = |log| {
                decode(|ctx| {
                    let mut z = zstd::Decoder::with_context(actual.as_slice(), ctx);
                    if let Some(log) = log {
                        z.window_log_max(log)?;
                    }
                    let mut bytes = vec![];
                    z.read_to_end(&mut bytes)?;
                    Ok(bytes)
                })
            };
            assert!(stream(Some(10)).is_err());
            assert_eq!(stream(None)?, data);
        }
        Ok(())
    }
}
