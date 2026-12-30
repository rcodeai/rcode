//! Conversion helpers from pinned [`RouteChain`]s to edit credit and dedup identities.
//!
//! Spec: TOOL-API-06, PROTO-API-04, PROTO-INV-05, PROTO-ACC-25

use super::{CreditDestination, CreditRouteIdentity, RouteHopIdentity};
use crate::virtual_access::RouteChain;
use rcode_protocol::{VirtualFileInstanceId, VirtualFileVersion};
use std::path::PathBuf;

/// Ordered credit hops for a pinned chain in request order.
pub(super) fn credit_hops(chain: &RouteChain) -> Vec<RouteHopIdentity> {
    chain
        .credit_identity()
        .hops
        .into_iter()
        .map(|hop| RouteHopIdentity {
            instance: hop.instance_id,
            prefix: hop.prefix,
            suffix: hop.suffix,
        })
        .collect()
}

/// Route-bound credit identity for a virtual final destination with its observed version.
pub(super) fn virtual_credit(chain: &RouteChain, version: VirtualFileVersion) -> CreditRouteIdentity {
    CreditRouteIdentity {
        hops: credit_hops(chain),
        destination: CreditDestination::Virtual { version },
    }
}

/// Route-bound credit identity for a disk final destination with its checked canonical path and
/// checked preimage identity token.
pub(super) fn disk_credit(
    chain: &RouteChain,
    path: PathBuf,
    preimage: Vec<u8>,
) -> CreditRouteIdentity {
    CreditRouteIdentity {
        hops: credit_hops(chain),
        destination: CreditDestination::Disk { path, preimage },
    }
}

/// Resolved final destination identity used for ordered deduplication and conflict rejection.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) enum FinalEndpointIdentity {
    Virtual(VirtualFileInstanceId, String, String),
    Disk(PathBuf),
}

pub(super) fn final_endpoint_identity(chain: &RouteChain) -> Option<FinalEndpointIdentity> {
    if let Some(target) = chain.virtual_target() {
        return Some(FinalEndpointIdentity::Virtual(
            target.instance_id(),
            target.prefix.to_ascii_lowercase(),
            target.suffix.clone(),
        ));
    }
    chain
        .disk_target()
        .map(|target| FinalEndpointIdentity::Disk(target.resolved_path().to_path_buf()))
}
