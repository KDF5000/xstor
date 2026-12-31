use xstor_core::crc32c::crc32c_append;

pub const UTCP_MAGIC: u16 = 0x5554; // "UT"
pub const UTCP_VERSION: u8 = 1;
pub const UTCP_HEADER_LEN: usize = 32;

/// Standard 1500-byte Ethernet MTU safe MSS (1360B + 32B uTCP + 8B UDP + 40B IPv6 = 1440B <= 1500B).
/// Eliminates IPv4/IPv6 fragmentation and kernel ip6frag reassembly table collapse under high-QPS traffic.
pub const DEFAULT_UTCP_MSS: usize = 1360;

pub mod flags {
    pub const SYN: u8 = 0x01;
    pub const ACK: u8 = 0x02;
    pub const DATA: u8 = 0x04;
    pub const FIN: u8 = 0x08;
    pub const RST: u8 = 0x10;
    pub const SACK: u8 = 0x20;
    pub const PING: u8 = 0x40;
}

/// Fixed 32-byte aligned uTCP wire header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UtcpHeader {
    pub flags: u8,
    pub conn_id: u32,
    pub seq: u32,
    pub ack: u32,
    /// 32-bit Selective ACK bitmask for out-of-order packets `[ack + 1 .. ack + 32]`.
    pub sack_mask: u32,
    /// Receiver advertised window in packets.
    pub window: u32,
    pub payload_len: u32,
}

impl UtcpHeader {
    /// Zero-extra-copy packet encoding with streaming SSE4.2 CRC32C.
    #[inline]
    pub fn encode_packet(&self, payload: &[u8]) -> Vec<u8> {
        let mut buf = Vec::with_capacity(UTCP_HEADER_LEN + payload.len());
        self.encode_packet_into(payload, &mut buf);
        buf
    }

    /// Zero-allocation packet encoding into a caller-owned reusable `Vec<u8>`.
    #[inline]
    pub fn encode_packet_into(&self, payload: &[u8], buf: &mut Vec<u8>) {
        buf.clear();
        buf.resize(UTCP_HEADER_LEN, 0);
        buf[0..2].copy_from_slice(&UTCP_MAGIC.to_le_bytes());
        buf[2] = UTCP_VERSION;
        buf[3] = self.flags;
        buf[4..8].copy_from_slice(&self.conn_id.to_le_bytes());
        buf[8..12].copy_from_slice(&self.seq.to_le_bytes());
        buf[12..16].copy_from_slice(&self.ack.to_le_bytes());
        buf[16..20].copy_from_slice(&self.sack_mask.to_le_bytes());
        buf[20..24].copy_from_slice(&self.window.to_le_bytes());
        buf[24..28].copy_from_slice(&(payload.len() as u32).to_le_bytes());

        let mut csum = crc32c_append(0, &buf[0..28]);
        if !payload.is_empty() {
            csum = crc32c_append(csum, payload);
            buf.extend_from_slice(payload);
        }
        buf[28..32].copy_from_slice(&csum.to_le_bytes());
    }

    #[inline]
    pub fn decode_packet(raw: &[u8]) -> Option<(Self, &[u8])> {
        if raw.len() < UTCP_HEADER_LEN {
            return None;
        }
        let magic = u16::from_le_bytes([raw[0], raw[1]]);
        if magic != UTCP_MAGIC || raw[2] != UTCP_VERSION {
            return None;
        }
        let payload_len = u32::from_le_bytes(raw[24..28].try_into().ok()?) as usize;
        if raw.len() < UTCP_HEADER_LEN + payload_len {
            return None;
        }
        let payload = &raw[UTCP_HEADER_LEN..UTCP_HEADER_LEN + payload_len];
        let expected_crc = u32::from_le_bytes(raw[28..32].try_into().ok()?);

        let mut crc = crc32c_append(0, &raw[0..28]);
        if !payload.is_empty() {
            crc = crc32c_append(crc, payload);
        }
        if crc != expected_crc {
            return None;
        }

        let hdr = Self {
            flags: raw[3],
            conn_id: u32::from_le_bytes(raw[4..8].try_into().ok()?),
            seq: u32::from_le_bytes(raw[8..12].try_into().ok()?),
            ack: u32::from_le_bytes(raw[12..16].try_into().ok()?),
            sack_mask: u32::from_le_bytes(raw[16..20].try_into().ok()?),
            window: u32::from_le_bytes(raw[20..24].try_into().ok()?),
            payload_len: payload_len as u32,
        };
        Some((hdr, payload))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_utcp_packet_roundtrip_and_corruption() {
        let hdr = UtcpHeader {
            flags: flags::DATA | flags::ACK,
            conn_id: 42,
            seq: 100,
            ack: 99,
            sack_mask: 0b101,
            window: 256,
            payload_len: 5,
        };
        let mut pkt = hdr.encode_packet(b"hello");
        let (decoded, payload) = UtcpHeader::decode_packet(&pkt).unwrap();
        assert_eq!(decoded, hdr);
        assert_eq!(payload, b"hello");

        pkt[UTCP_HEADER_LEN] ^= 0x01;
        assert!(UtcpHeader::decode_packet(&pkt).is_none());
    }
}
