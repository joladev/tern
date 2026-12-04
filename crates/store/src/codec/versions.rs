use serde::{Deserialize, Serialize};
use types::{
    AppviewVerification, Did, Enrichment, Handle, MiniDoc, PdsUrl, Profile, SigningKey, Status,
};

// This file lists out types that have been superseded by newer
// versions, and then moved here with a `V{N}` suffix, in order to
// support the codec translation layer `from_version` implementations.

#[cfg(test)]
#[derive(Serialize)]
pub(super) struct AccountV1 {
    pub handle: Option<types::Handle>,
    pub profile: Profile,
    pub active: bool,
    pub verification: Option<AppviewVerification>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct JobV1 {
    pub did: Did,
    pub seen: FactsV1,
}

#[derive(Default, Deserialize, Serialize)]
pub(super) struct FactsV1 {
    pub mini_doc: Option<MiniDoc>,
    pub profile: Option<Profile>,
    pub status: Option<Status>,
    pub enrichment: Option<Enrichment>,
    pub verification: Option<Option<AppviewVerification>>,
}

#[derive(Default, Deserialize, Serialize)]
pub struct AccountV2 {
    pub handle: Option<Handle>,
    pub profile: Profile,
    pub active: bool,
    pub verification: Option<AppviewVerification>,
    pub pds_url: Option<PdsUrl>,
    pub signing_key: Option<SigningKey>,
}
