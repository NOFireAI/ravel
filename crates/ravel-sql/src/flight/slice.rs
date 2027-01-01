//! Worker-side verification of a SQL slice capability (ADR-1689 decision 2).
//!
//! A slice `DoGet` carries no client credential. The slice ticket is the
//! capability: a keyed MAC under the slice key over the tenant, the deadline,
//! the slice position, and the exact segment set. Verification is stateless:
//! the MAC under any configured slice key, `is_expired` against the injected
//! clock, `slice_count > 1`, and the listener role the server mounted the
//! service in. The slice executes under the ticket's tenant; `FlightAuth` is
//! never consulted on this path.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tonic::Status;

use crate::flight_ticket::{FlightTicket, FlightTicketError, SqlTicketKeys, TicketSurface};

/// Which Flight surfaces a listener serves (ADR-1689 decision 1). The server
/// supplies it when it mounts the service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FlightListenerRole {
    /// Both the client Flight SQL surface and slice `DoGet`, on one listener:
    /// the default for an embedding that mounts the service once. ravel-server
    /// mounts `ClientOnly` and `SliceOnly` instead (ADR-1689 decision 4).
    #[default]
    Combined,
    /// The public listener once a dedicated fragment listener is configured:
    /// the client surface only. A slice ticket is refused outright.
    ClientOnly,
    /// The dedicated fragment listener: slice `DoGet` only. Every client
    /// method is refused with `permission_denied`.
    SliceOnly,
}

impl FlightListenerRole {
    /// Whether this listener serves slice `DoGet`.
    pub fn serves_slices(self) -> bool {
        matches!(self, Self::Combined | Self::SliceOnly)
    }

    /// Whether this listener serves the client Flight SQL surface.
    pub fn serves_clients(self) -> bool {
        matches!(self, Self::Combined | Self::ClientOnly)
    }
}

/// The closed reason label for a refused slice capability, matching the
/// fragment capability counter's shape. Every refusal increments exactly one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SliceReject {
    /// The `DoGet` carried no slice ticket at all, or a handle too short or
    /// too malformed to be one, so no MAC was ever checked.
    Missing,
    /// The ticket did not verify under any configured slice key, and not
    /// under a client key either.
    BadMac,
    /// The ticket's `deadline_ns` is at or before the injected clock.
    Expired,
    /// The ticket is for another surface: a client whole-set ticket presented
    /// as a slice, a slice-key ticket that is not a slice (`slice_count <= 1`),
    /// a slice-key ticket in a version this build does not decode, or a slice
    /// ticket presented on a listener that serves no slices.
    WrongSurface,
}

impl SliceReject {
    /// Every reason, in the fixed order the counters are indexed by.
    pub const ALL: [SliceReject; 4] = [
        SliceReject::Missing,
        SliceReject::BadMac,
        SliceReject::Expired,
        SliceReject::WrongSurface,
    ];

    /// The stable `reason` metric label value.
    pub fn reason(self) -> &'static str {
        match self {
            SliceReject::Missing => "missing",
            SliceReject::BadMac => "bad_mac",
            SliceReject::Expired => "expired",
            SliceReject::WrongSurface => "wrong_surface",
        }
    }

    fn index(self) -> usize {
        match self {
            SliceReject::Missing => 0,
            SliceReject::BadMac => 1,
            SliceReject::Expired => 2,
            SliceReject::WrongSurface => 3,
        }
    }

    /// The status a refused `DoGet` answers with. A missing, forged, or
    /// expired capability is `unauthenticated`, as on the fragment lane; a
    /// valid ticket on the wrong surface is `permission_denied`. The message
    /// names the reason label.
    pub fn status(self) -> Status {
        let message = format!("slice fetch rejected: {}", self.reason());
        match self {
            SliceReject::WrongSurface => Status::permission_denied(message),
            SliceReject::Missing | SliceReject::BadMac | SliceReject::Expired => {
                Status::unauthenticated(message)
            }
        }
    }
}

/// Per-reason counts of refused slice capabilities. Cloning shares the counts,
/// so the server can export them as a labeled counter.
#[derive(Debug, Clone, Default)]
pub struct SliceRejectCounters {
    inner: Arc<[AtomicU64; 4]>,
}

impl SliceRejectCounters {
    /// Refusals counted under `reason`.
    pub fn get(&self, reason: SliceReject) -> u64 {
        self.inner[reason.index()].load(Ordering::Relaxed)
    }

    /// Every reason's count paired with its `reason` label.
    pub fn by_reason(&self) -> [(&'static str, u64); 4] {
        SliceReject::ALL.map(|reason| (reason.reason(), self.get(reason)))
    }

    pub(super) fn record(&self, reason: SliceReject) {
        self.inner[reason.index()].fetch_add(1, Ordering::Relaxed);
    }
}

/// Verify `handle` as a slice capability at `now_ns`. The checks run in a
/// fixed order (present, MAC, expiry, slice count) so a ticket that fails
/// several ways is attributed to the first. A handle the decoder reports as
/// truncated is counted as missing, not as a bad MAC: before the MAC is
/// checked that means shorter than the smallest ticket, and after it only a
/// payload that verified yet ends early. A ticket version this build does not
/// decode is only reported after its MAC verified under a slice key, so it is
/// an authentic slice this worker cannot serve (a newer coordinator during a
/// rolling upgrade): wrong surface, not a bad MAC. The role is checked by the
/// caller, which decides whether a `DoGet` is a slice fetch at all.
pub(super) fn verify_slice(
    keys: &SqlTicketKeys,
    handle: &[u8],
    now_ns: i64,
) -> Result<FlightTicket, SliceReject> {
    if handle.is_empty() {
        return Err(SliceReject::Missing);
    }
    let ticket = match keys.decode(handle, TicketSurface::Slice) {
        Ok(ticket) => ticket,
        Err(FlightTicketError::Truncated) => return Err(SliceReject::Missing),
        Err(FlightTicketError::UnsupportedVersion(_)) => return Err(SliceReject::WrongSurface),
        Err(_) if keys.decode(handle, TicketSurface::Client).is_ok() => {
            return Err(SliceReject::WrongSurface);
        }
        Err(_) => return Err(SliceReject::BadMac),
    };
    check_slice_claims(ticket, now_ns)
}

/// The checks after the MAC, for a ticket that already verified under a slice
/// key: expiry, then `slice_count > 1`, then no pinned Parquet table. A slice
/// fetch serves the raw samples scan over its pinned segments and never reads
/// a manifest, so a ticket that names a Parquet table is not a slice this
/// worker can serve, and is refused rather than read at the table's newest
/// version.
pub(super) fn check_slice_claims(
    ticket: FlightTicket,
    now_ns: i64,
) -> Result<FlightTicket, SliceReject> {
    if ticket.is_expired(now_ns) {
        return Err(SliceReject::Expired);
    }
    if ticket.slice_count <= 1 || !ticket.parquet_tables.is_empty() {
        return Err(SliceReject::WrongSurface);
    }
    Ok(ticket)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    const NOW_NS: i64 = 1_000;

    fn slice_ticket() -> FlightTicket {
        FlightTicket {
            tenant: ravel_types::TenantId::new("acme").hash(),
            statement: String::new(),
            segments: Vec::new(),
            min_commit_tokens: Vec::new(),
            now_ns: NOW_NS,
            deadline_ns: NOW_NS + 1_000,
            slice_index: 0,
            slice_count: 2,
            pending_erasure: Vec::new(),
            declared_columns: Vec::new(),
            parquet_tables: Vec::new(),
            budgets: None,
            signal_groups: Vec::new(),
        }
    }

    /// A slice fetch reads no manifest, so a slice capability that names a
    /// Parquet table is refused as not a slice, under a valid MAC, rather than
    /// served without the table or read at its newest version.
    #[test]
    fn a_slice_ticket_naming_a_parquet_table_is_refused() {
        let keys = SqlTicketKeys::from_file_key(&[0x42; 32]);
        let pinned = FlightTicket {
            parquet_tables: vec![crate::parquet::ParquetPin {
                table: "hits".to_string(),
                version: 3,
            }],
            ..slice_ticket()
        };
        let encoded = keys.encode(&pinned, TicketSurface::Slice).expect("encode");
        assert_eq!(
            verify_slice(&keys, &encoded, NOW_NS),
            Err(SliceReject::WrongSurface)
        );
        let plain = keys
            .encode(&slice_ticket(), TicketSurface::Slice)
            .expect("encode");
        assert_eq!(verify_slice(&keys, &plain, NOW_NS), Ok(slice_ticket()));
    }

    /// A handle cut short of the smallest possible ticket never reaches a MAC
    /// check, so it is counted as missing; the same ticket at full length with
    /// its MAC flipped is the bad MAC case.
    #[test]
    fn a_truncated_slice_handle_is_missing_not_bad_mac() {
        let keys = SqlTicketKeys::from_file_key(&[0x42; 32]);
        let encoded = keys
            .encode(&slice_ticket(), TicketSurface::Slice)
            .expect("encode");
        assert_eq!(
            verify_slice(&keys, &encoded, NOW_NS).expect("the full handle verifies"),
            slice_ticket()
        );

        // A ticket with no statement, pins or columns is the smallest one the
        // decoder accepts, so 102 bytes is the full handle verified above and
        // 101 is the longest length the guard still refuses.
        assert_eq!(encoded.len(), 102, "the fixture sits on the length guard");
        for len in [1, 4, 16, 32, 101] {
            assert_eq!(
                verify_slice(&keys, &encoded[..len], NOW_NS),
                Err(SliceReject::Missing),
                "a {len}-byte prefix of a slice ticket"
            );
        }

        let mut forged = encoded.clone();
        let last = forged.len() - 1;
        forged[last] ^= 0x01;
        assert_eq!(
            verify_slice(&keys, &forged, NOW_NS),
            Err(SliceReject::BadMac),
            "a 102-byte handle clears the length guard, so its MAC is checked"
        );
    }

    /// A slice ticket in a version newer than this build decodes, signed
    /// under a slice key, is the rolling-upgrade case: an authentic slice this
    /// worker cannot read. It is refused as the wrong surface, so skew is not
    /// counted as a forgery; the same handle with its MAC flipped still is.
    #[test]
    fn a_newer_slice_ticket_version_is_wrong_surface_not_bad_mac() {
        let keys = SqlTicketKeys::from_file_key(&[0x42; 32]);
        let encoded = keys
            .encode(&slice_ticket(), TicketSurface::Slice)
            .expect("encode");
        let mut body = encoded[..encoded.len() - 32].to_vec();
        let newer = crate::flight_ticket::VERSION_SAMPLES_SLICE + 1;
        body[4] = newer;
        let tag = blake3::keyed_hash(keys.mint_key(TicketSurface::Slice), &body);
        body.extend_from_slice(tag.as_bytes());
        assert_eq!(
            keys.decode(&body, TicketSurface::Slice),
            Err(FlightTicketError::UnsupportedVersion(newer))
        );
        assert_eq!(
            verify_slice(&keys, &body, NOW_NS),
            Err(SliceReject::WrongSurface)
        );

        let last = body.len() - 1;
        body[last] ^= 0x01;
        assert_eq!(verify_slice(&keys, &body, NOW_NS), Err(SliceReject::BadMac));
    }

    /// A slice ticket is never version 10. One carrying signal groups, signed
    /// directly under the slice mint key past the surface's own encode check,
    /// is refused on its version as the wrong surface, never decoded into a
    /// slice.
    #[test]
    fn a_v10_ticket_on_the_slice_surface_is_wrong_surface() {
        let keys = SqlTicketKeys::from_file_key(&[0x42; 32]);
        let grouped = FlightTicket {
            statement: "SELECT s.ts FROM samples s JOIN logs l ON s.ts = l.ts".to_owned(),
            signal_groups: [
                crate::executor::TargetSignal::Metrics,
                crate::executor::TargetSignal::Logs,
            ]
            .into_iter()
            .map(|signal| crate::flight_ticket::SignalGroup {
                signal,
                segments: Vec::new(),
                pending_erasure: Vec::new(),
            })
            .collect(),
            ..slice_ticket()
        };
        let bytes = grouped
            .encode(keys.mint_key(TicketSurface::Slice))
            .expect("encode");
        assert_eq!(bytes[4], 10);
        assert_eq!(
            keys.decode(&bytes, TicketSurface::Slice),
            Err(FlightTicketError::UnsupportedVersion(10))
        );
        assert_eq!(
            verify_slice(&keys, &bytes, NOW_NS),
            Err(SliceReject::WrongSurface)
        );
    }
}
