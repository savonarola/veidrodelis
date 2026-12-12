/*
 * Copyright (c) 2000-2010 Marc Alexander Lehmann <schmorp@schmorp.de>
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 *   1. Redistributions of source code must retain the above copyright notice,
 *      this list of conditions and the following disclaimer.
 *   2. Redistributions in binary form must reproduce the above copyright
 *      notice, this list of conditions and the following disclaimer in the
 *      documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY THE AUTHOR ``AS IS'' AND ANY EXPRESS OR IMPLIED
 * WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF
 * MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO
 * EVENT SHALL THE AUTHOR BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
 * SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO,
 * PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY,
 * WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR
 * OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED
 * OF THE POSSIBILITY OF SUCH DAMAGE.
 */

pub(crate) fn lzf_decompress(mut input: &[u8], expected_len: usize) -> Result<Vec<u8>, String> {
    const INVALID: &str = "lzf_decompression_failed";
    let mut output = Vec::new();
    while let Some((&control, rest)) = input.split_first() {
        input = rest;
        if control < 32 {
            let len = usize::from(control) + 1;
            let (literal, rest) = input.split_at_checked(len).ok_or(INVALID)?;
            if len > expected_len - output.len() {
                return Err(INVALID.into());
            }
            output.extend_from_slice(literal);
            input = rest;
        } else {
            let mut len = usize::from(control >> 5);
            if len == 7 {
                let (&extra, rest) = input.split_first().ok_or(INVALID)?;
                len += usize::from(extra);
                input = rest;
            }
            len += 2;
            let (&low, rest) = input.split_first().ok_or(INVALID)?;
            input = rest;
            let distance = (usize::from(control & 31) << 8) + usize::from(low) + 1;
            if distance > output.len() || len > expected_len - output.len() {
                return Err(INVALID.into());
            }
            for _ in 0..len {
                output.push(output[output.len() - distance]);
            }
        }
    }
    if output.len() != expected_len {
        return Err("lzf_size_mismatch".into());
    }
    Ok(output)
}
