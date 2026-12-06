//! Recording of pushed tracks (opngw ADR-0155 §4): audio as Ogg/Opus (RFC 7845), video as IVF
//! (VP8, VP9, AV1) and H.264 as an Annex B stream. Each writer turns frames into bytes the media
//! node sends to the control plane, which writes them into the tenant's bucket.

/// A container for one track.
#[derive(Debug)]
pub enum Writer {
    Ogg(OggOpus),
    Ivf(Ivf),
    Raw,
}

impl Writer {
    /// The writer for a codec name (`opus`, `vp8`, `vp9`, `av1`, `h264`); `None` for others.
    #[must_use]
    pub fn for_codec(codec: &str, serial: u32) -> Option<(Self, &'static str)> {
        match codec {
            "opus" => Some((Self::Ogg(OggOpus::new(serial)), "ogg")),
            "vp8" => Some((Self::Ivf(Ivf::new(*b"VP80")), "ivf")),
            "vp9" => Some((Self::Ivf(Ivf::new(*b"VP90")), "ivf")),
            "av1" => Some((Self::Ivf(Ivf::new(*b"AV01")), "ivf")),
            "h264" => Some((Self::Raw, "h264")),
            _ => None,
        }
    }

    /// The bytes for one frame; `time` in units of `rate` per second.
    pub fn frame(&mut self, data: &[u8], time: u64, rate: u64) -> Vec<u8> {
        match self {
            Self::Ogg(w) => w.packet(data, time, rate),
            Self::Ivf(w) => w.frame(data, time, rate),
            Self::Raw => data.to_vec(),
        }
    }

    /// The closing bytes (Ogg's end-of-stream page).
    pub fn finish(&mut self) -> Vec<u8> {
        match self {
            Self::Ogg(w) => w.finish(),
            Self::Ivf(_) | Self::Raw => Vec::new(),
        }
    }
}

/// IVF: a 32-byte header, then 12 bytes of size and timestamp before every frame.
#[derive(Debug)]
pub struct Ivf {
    fourcc: [u8; 4],
    started: bool,
    first: Option<u64>,
}

impl Ivf {
    #[must_use]
    pub fn new(fourcc: [u8; 4]) -> Self {
        Self {
            fourcc,
            started: false,
            first: None,
        }
    }

    /// The bytes of a frame (with the file header before the first), timestamps in 1/90000 s.
    pub fn frame(&mut self, data: &[u8], time: u64, rate: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(data.len() + 44);
        if !self.started {
            self.started = true;
            out.extend_from_slice(b"DKIF");
            out.extend_from_slice(&0u16.to_le_bytes());
            out.extend_from_slice(&32u16.to_le_bytes());
            out.extend_from_slice(&self.fourcc);
            // Width and height are in the bitstream; players read them from there.
            out.extend_from_slice(&640u16.to_le_bytes());
            out.extend_from_slice(&480u16.to_le_bytes());
            out.extend_from_slice(&90_000u32.to_le_bytes());
            out.extend_from_slice(&1u32.to_le_bytes());
            out.extend_from_slice(&0u32.to_le_bytes());
            out.extend_from_slice(&0u32.to_le_bytes());
        }
        let first = *self.first.get_or_insert(time);
        let pts = (time.saturating_sub(first)) * 90_000 / rate.max(1);
        out.extend_from_slice(&u32::try_from(data.len()).unwrap_or(u32::MAX).to_le_bytes());
        out.extend_from_slice(&pts.to_le_bytes());
        out.extend_from_slice(data);
        out
    }
}

/// Ogg/Opus: `OpusHead` and `OpusTags`, then one page per packet with the granule position in
/// 48 kHz samples.
#[derive(Debug)]
pub struct OggOpus {
    serial: u32,
    sequence: u32,
    started: bool,
    first: Option<u64>,
    granule: u64,
}

fn crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    for (i, entry) in table.iter_mut().enumerate() {
        let mut r = u32::try_from(i).unwrap_or(0) << 24;
        for _ in 0..8 {
            r = if r & 0x8000_0000 != 0 {
                (r << 1) ^ 0x04c1_1db7
            } else {
                r << 1
            };
        }
        *entry = r;
    }
    table
}

/// The Ogg page checksum (CRC-32, polynomial 0x04c11db7, not reflected).
#[must_use]
pub fn ogg_crc(data: &[u8]) -> u32 {
    let table = crc_table();
    data.iter().fold(0u32, |crc, b| {
        (crc << 8) ^ table[usize::from(u8::try_from(crc >> 24).unwrap_or(0) ^ b)]
    })
}

impl OggOpus {
    #[must_use]
    pub fn new(serial: u32) -> Self {
        Self {
            serial,
            sequence: 0,
            started: false,
            first: None,
            granule: 0,
        }
    }

    fn page(&mut self, kind: u8, granule: u64, packet: &[u8]) -> Vec<u8> {
        let mut segments = Vec::new();
        let mut left = packet.len();
        loop {
            let n = left.min(255);
            segments.push(u8::try_from(n).unwrap_or(255));
            left -= n;
            if n < 255 {
                break;
            }
        }
        let mut page = Vec::with_capacity(27 + segments.len() + packet.len());
        page.extend_from_slice(b"OggS");
        page.push(0);
        page.push(kind);
        page.extend_from_slice(&granule.to_le_bytes());
        page.extend_from_slice(&self.serial.to_le_bytes());
        page.extend_from_slice(&self.sequence.to_le_bytes());
        page.extend_from_slice(&0u32.to_le_bytes());
        page.push(u8::try_from(segments.len()).unwrap_or(255));
        page.extend_from_slice(&segments);
        page.extend_from_slice(packet);
        let crc = ogg_crc(&page);
        page[22..26].copy_from_slice(&crc.to_le_bytes());
        self.sequence += 1;
        page
    }

    /// The pages of one Opus packet (with the headers before the first).
    pub fn packet(&mut self, data: &[u8], time: u64, rate: u64) -> Vec<u8> {
        let mut out = Vec::new();
        if !self.started {
            self.started = true;
            let mut head = b"OpusHead".to_vec();
            head.push(1);
            head.push(2);
            head.extend_from_slice(&312u16.to_le_bytes());
            head.extend_from_slice(&48_000u32.to_le_bytes());
            head.extend_from_slice(&0u16.to_le_bytes());
            head.push(0);
            out.extend(self.page(2, 0, &head));
            let mut tags = b"OpusTags".to_vec();
            tags.extend_from_slice(&5u32.to_le_bytes());
            tags.extend_from_slice(b"opngw");
            tags.extend_from_slice(&0u32.to_le_bytes());
            out.extend(self.page(0, 0, &tags));
        }
        let first = *self.first.get_or_insert(time);
        // The packet's end: its start plus 20 ms (opngw's SFU sees 20 ms frames from browsers).
        self.granule = (time.saturating_sub(first)) * 48_000 / rate.max(1) + 960;
        let granule = self.granule;
        out.extend(self.page(0, granule, data));
        out
    }

    /// The end-of-stream page.
    pub fn finish(&mut self) -> Vec<u8> {
        if !self.started {
            return Vec::new();
        }
        let granule = self.granule;
        self.page(4, granule, &[])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ogg_pages_carry_a_valid_checksum() {
        // The CRC of "OggS" page data is checked by recomputing it with the field zeroed.
        let mut w = OggOpus::new(7);
        let bytes = w.packet(&[0xfc, 0xff, 0xfe], 0, 48_000);
        assert_eq!(&bytes[..4], b"OggS");
        let first_len = 27 + usize::from(bytes[26]) + usize::from(bytes[27]);
        let mut page = bytes[..first_len].to_vec();
        let crc = u32::from_le_bytes(page[22..26].try_into().unwrap());
        page[22..26].copy_from_slice(&[0; 4]);
        assert_eq!(ogg_crc(&page), crc);
        assert_eq!(&page[28..36], b"OpusHead");
        assert_eq!(page[5], 2, "beginning of stream");
        let end = w.finish();
        assert_eq!(end[5], 4, "end of stream");
        assert_eq!(ogg_crc(b"123456789"), 0x89a1_897f);
    }

    #[test]
    fn ivf_header_and_frames() {
        let mut w = Ivf::new(*b"VP80");
        let first = w.frame(&[1, 2, 3], 90_000, 90_000);
        assert_eq!(&first[..4], b"DKIF");
        assert_eq!(&first[8..12], b"VP80");
        assert_eq!(first.len(), 32 + 12 + 3);
        let second = w.frame(&[4], 93_000, 90_000);
        assert_eq!(u32::from_le_bytes(second[..4].try_into().unwrap()), 1);
        assert_eq!(u64::from_le_bytes(second[4..12].try_into().unwrap()), 3_000);
        assert!(Writer::for_codec("opus", 1).is_some() && Writer::for_codec("g711", 1).is_none());
    }
}
