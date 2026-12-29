//! Safe LZ4 block codec for `events.payload`: `[MAGIC][raw length: u32 LE][LZ4 block]`.

const MAGIC: u8 = 1;
const HASH_BITS: u32 = 12;
const MIN_MATCH: usize = 4;
/// Hard output bound, so crafted blobs passed to `rem_lz4_decode` cannot balloon.
pub const MAX_DECOMPRESSED_BYTES: usize = 64 * 1024;

/// `None` when `src` is larger than the decoder would accept.
pub fn compress(src: &[u8]) -> Option<Vec<u8>> {
    if src.len() > MAX_DECOMPRESSED_BYTES {
        return None;
    }
    let mut out = Vec::with_capacity(src.len() / 2 + 16);
    out.push(MAGIC);
    out.extend((src.len() as u32).to_le_bytes());

    let word = |i: usize| u32::from_le_bytes([src[i], src[i + 1], src[i + 2], src[i + 3]]);
    let slot = |w: u32| (w.wrapping_mul(2_654_435_761) >> (32 - HASH_BITS)) as usize;
    // Positions fit u16; an unset slot reads as 0, which the word comparison validates.
    let mut table = [0u16; 1 << HASH_BITS];
    let (mut anchor, mut i) = (0, 1);
    // LZ4 end rules: matches start >= 12 bytes before the end, and the last 5 bytes are literals.
    while i + 12 <= src.len() {
        let w = word(i);
        let mut from = std::mem::replace(&mut table[slot(w)], i as u16) as usize;
        if word(from) != w {
            i += 1 + ((i - anchor) >> 6);
            continue;
        }
        while i > anchor && from > 0 && src[i - 1] == src[from - 1] {
            i -= 1;
            from -= 1;
        }
        let ahead = src[i + MIN_MATCH..src.len() - 5].iter().zip(&src[from + MIN_MATCH..]);
        let extra = ahead.take_while(|(a, b)| a == b).count();
        put_sequence(&mut out, &src[anchor..i], Some((i - from, extra)));
        i += MIN_MATCH + extra;
        anchor = i;
        table[slot(word(i - 2))] = (i - 2) as u16;
    }
    put_sequence(&mut out, &src[anchor..], None);
    Some(out)
}

fn put_sequence(out: &mut Vec<u8>, literals: &[u8], copy: Option<(usize, usize)>) {
    let extra = copy.map_or(0, |(_, n)| n);
    out.push((literals.len().min(15) << 4 | extra.min(15)) as u8);
    put_length(out, literals.len());
    out.extend_from_slice(literals);
    if let Some((offset, _)) = copy {
        out.extend((offset as u16).to_le_bytes());
        put_length(out, extra);
    }
}

fn put_length(out: &mut Vec<u8>, n: usize) {
    if let Some(rest) = n.checked_sub(15) {
        out.extend(std::iter::repeat_n(255, rest / 255));
        out.push((rest % 255) as u8);
    }
}

pub fn decompress(blob: &[u8]) -> Result<Vec<u8>, &'static str> {
    let Some((&[MAGIC, a, b, c, d], mut src)) = blob.split_first_chunk() else {
        return Err("invalid LZ4 payload header");
    };
    let size = u32::from_le_bytes([a, b, c, d]) as usize;
    if size > MAX_DECOMPRESSED_BYTES {
        return Err("LZ4 payload exceeds 64 KiB");
    }
    let mut out = Vec::with_capacity(size);
    loop {
        let token = usize::from(take(&mut src, 1)?[0]);
        let n = take_length(&mut src, token >> 4)?;
        if n > size - out.len() {
            return Err("LZ4 payload overruns its declared length");
        }
        out.extend_from_slice(take(&mut src, n)?);
        if src.is_empty() {
            return if out.len() == size { Ok(out) } else { Err("LZ4 payload is shorter than declared") };
        }
        let offset = take(&mut src, 2)?;
        let offset = usize::from(u16::from_le_bytes([offset[0], offset[1]]));
        let mut n = take_length(&mut src, token & 15)? + MIN_MATCH;
        let start = out.len().checked_sub(offset).filter(|_| offset > 0).ok_or("invalid LZ4 offset")?;
        // Blocks end in literals, so a match that completes the output means trailing garbage.
        if n >= size - out.len() {
            return Err("LZ4 payload overruns its declared length");
        }
        while n > 0 {
            let step = n.min(out.len() - start);
            out.extend_from_within(start..start + step);
            n -= step;
        }
    }
}

fn take<'a>(src: &mut &'a [u8], n: usize) -> Result<&'a [u8], &'static str> {
    let (head, rest) = src.split_at_checked(n).ok_or("truncated LZ4 payload")?;
    *src = rest;
    Ok(head)
}

fn take_length(src: &mut &[u8], nibble: usize) -> Result<usize, &'static str> {
    let mut n = nibble;
    if nibble == 15 {
        loop {
            let b = take(src, 1)?[0];
            n += usize::from(b);
            if n > MAX_DECOMPRESSED_BYTES {
                return Err("LZ4 payload exceeds 64 KiB");
            }
            if b != 255 {
                break;
            }
        }
    }
    Ok(n)
}
