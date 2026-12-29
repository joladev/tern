use serde::Deserialize;
use types::{Did, Profile, ProfileChange, ProfileRecord};

const PROFILE_COLLECTION: &str = "app.bsky.actor.profile";
const PROFILE_RKEY: &str = "self";
const DELETED_STATUS: &str = "deleted";

#[derive(Debug, PartialEq)]
pub enum Frame {
    Event(Event),
    Ignored,
    Failed(String),
}

#[derive(Debug, PartialEq)]
pub struct Event {
    pub seq: u64,
    pub did: Did,
    pub kind: EventKind,
    pub time: Option<jiff::Timestamp>,
}

#[derive(Debug, PartialEq)]
pub enum EventKind {
    Identity,
    Profile(ProfileChange),
    Status { active: bool },
    Deleted,
}

#[derive(Debug, thiserror::Error)]
#[error("failed to parse Jetstream frame")]
pub struct ParseError(#[source] serde_json::Error);

#[derive(Deserialize)]
#[serde(tag = "$type")]
enum RawFrame {
    #[serde(rename = "message")]
    Message { payload: serde_json::Value },
    #[serde(rename = "error")]
    Error { error: String },
}

#[derive(Deserialize)]
#[serde(tag = "$type")]
enum Payload {
    #[serde(rename = "network.bsky.jetstream.subscribeEvents#identity")]
    Identity { seq: u64, did: Did, time: String },
    #[serde(rename = "network.bsky.jetstream.subscribeEvents#account")]
    Account {
        seq: u64,
        did: Did,
        time: String,
        account: AccountStatus,
    },
    #[serde(rename = "network.bsky.jetstream.subscribeEvents#commit")]
    Commit {
        seq: u64,
        did: Did,
        time: String,
        collection: String,
        rkey: String,
        cid: Option<String>,
        record: Option<ProfileRecord>,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct AccountStatus {
    active: bool,
    status: Option<String>,
}

impl Frame {
    pub fn parse(text: &str) -> Result<Frame, ParseError> {
        let raw: RawFrame = serde_json::from_str(text).map_err(ParseError)?;
        let payload = match raw {
            RawFrame::Error { error } => return Ok(Frame::Failed(error)),
            RawFrame::Message { payload } => payload,
        };

        let event = match serde_json::from_value(payload).map_err(ParseError)? {
            Payload::Identity { seq, did, time } => event(seq, did, &time, EventKind::Identity),
            Payload::Account {
                seq,
                did,
                time,
                account,
            } => event(seq, did, &time, account.into_kind()),
            Payload::Commit {
                seq,
                did,
                time,
                collection,
                cid,
                record,
                rkey,
            } if collection == PROFILE_COLLECTION && rkey == PROFILE_RKEY => match record {
                Some(record) => {
                    let profile = Profile::from_record(record, cid);
                    event(
                        seq,
                        did,
                        &time,
                        EventKind::Profile(ProfileChange::Found(profile)),
                    )
                }
                None => event(seq, did, &time, EventKind::Profile(ProfileChange::Removed)),
            },
            Payload::Commit { .. } | Payload::Other => {
                return Ok(Frame::Ignored);
            }
        };
        Ok(Frame::Event(event))
    }
}

fn event(seq: u64, did: Did, time: &str, kind: EventKind) -> Event {
    Event {
        seq,
        did,
        kind,
        time: time.parse().ok(),
    }
}

impl AccountStatus {
    fn into_kind(self) -> EventKind {
        if self.status.as_deref() == Some(DELETED_STATUS) {
            return EventKind::Deleted;
        }
        EventKind::Status {
            active: self.active,
        }
    }
}

#[cfg(test)]
mod tests {
    use types::{Datetime, SelfLabels};

    use super::*;

    fn did() -> Did {
        "did:plc:aliceaaaaaaaaaaaaaaaaaaa".parse().unwrap()
    }

    fn event(seq: u64, did: Did, time: &str, kind: EventKind) -> Frame {
        Frame::Event(super::event(seq, did, time, kind))
    }

    #[test]
    fn parses_a_profile_commit() {
        let frame = Frame::parse(
            r#"{"$type":"message","payload":{
                "$type":"network.bsky.jetstream.subscribeEvents#commit",
                "cid":"bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa","collection":"app.bsky.actor.profile",
                "did":"did:plc:aliceaaaaaaaaaaaaaaaaaaa","operation":"update",
                "record":{"$type":"app.bsky.actor.profile",
                    "avatar":{"$type":"blob","mimeType":"image/jpeg",
                        "ref":{"$link":"bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa"},"size":1},
                    "createdAt":"2024-11-16T16:08:49.713Z",
                    "displayName":"Alice",
                    "labels":{"$type":"com.atproto.label.defs#selfLabels",
                        "values":[{"val":"porn"}]}},
                "rev":"3mzb","rkey":"self","seq":7,
                "time":"t"}}"#,
        )
        .unwrap();

        let created_at = "2024-11-16T16:08:49.713Z".to_owned();
        let self_labels = SelfLabels {
            values: vec!["porn".to_owned()],
            cid: "bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa"
                .parse()
                .ok(),
            created_at: Datetime::try_from(created_at).ok(),
        };
        let profile = Profile {
            display_name: Some("Alice".to_owned()),
            avatar_cid: "bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa"
                .parse()
                .ok(),
            self_labels: Some(self_labels),
        };
        let kind = EventKind::Profile(ProfileChange::Found(profile));
        assert_eq!(frame, event(7, did(), "t", kind));
    }

    #[test]
    fn reads_legacy_avatar_blobs() {
        let frame = Frame::parse(
            r#"{"$type":"message","payload":{
                "$type":"network.bsky.jetstream.subscribeEvents#commit",
                "collection":"app.bsky.actor.profile","did":"did:plc:aliceaaaaaaaaaaaaaaaaaaa",
                "operation":"update","rev":"3mzb","rkey":"self","seq":7,
                "time":"t","record":{"avatar":{
                    "cid":"bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa","mimeType":"image/jpeg"}}}}"#,
        )
        .unwrap();

        let profile = Profile {
            avatar_cid: "bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa"
                .parse()
                .ok(),
            ..Profile::default()
        };
        let kind = EventKind::Profile(ProfileChange::Found(profile));
        assert_eq!(frame, event(7, did(), "t", kind));
    }

    #[test]
    fn profile_deletion_clears_the_profile() {
        let frame = Frame::parse(
            r#"{"$type":"message","payload":{
                "$type":"network.bsky.jetstream.subscribeEvents#commit",
                "collection":"app.bsky.actor.profile",
                "did":"did:plc:aliceaaaaaaaaaaaaaaaaaaa","operation":"delete",
                "rev":"3mzb","rkey":"self","seq":8,"time":"t"}}"#,
        )
        .unwrap();

        let kind = EventKind::Profile(ProfileChange::Removed);
        assert_eq!(frame, event(8, did(), "t", kind));
    }

    #[test]
    fn parses_an_identity_event_without_a_handle() {
        let frame = Frame::parse(
            r#"{"$type":"message","payload":{
                "$type":"network.bsky.jetstream.subscribeEvents#identity",
                "did":"did:plc:aliceaaaaaaaaaaaaaaaaaaa","seq":9,"time":"t",
                "identity":{"did":"did:plc:alice","seq":1,"time":"t"}}}"#,
        )
        .unwrap();

        let kind = EventKind::Identity;
        assert_eq!(frame, event(9, did(), "t", kind));
    }

    #[test]
    fn distinguishes_deleted_accounts_from_deactivated_ones() {
        let account = |status: &str| {
            let text = format!(
                r#"{{"$type":"message","payload":{{
                "$type":"network.bsky.jetstream.subscribeEvents#account",
                "did":"did:plc:aliceaaaaaaaaaaaaaaaaaaa","seq":10,"time":"t",
                "account":{{"active":false,"status":"{status}"}}}}}}"#,
            );
            match Frame::parse(&text).unwrap() {
                Frame::Event(event) => event.kind,
                frame => panic!("unexpected frame {frame:?}"),
            }
        };

        assert_eq!(account("deleted"), EventKind::Deleted);
        assert_eq!(account("deactivated"), EventKind::Status { active: false });
    }

    #[test]
    fn keeps_the_event_time() {
        let frame = Frame::parse(
            r#"{"$type":"message","payload":{
                "$type":"network.bsky.jetstream.subscribeEvents#identity",
                "did":"did:plc:aliceaaaaaaaaaaaaaaaaaaa","seq":9,
                "time":"2026-11-01T21:23:20.065112Z"}}"#,
        )
        .unwrap();

        let Frame::Event(event) = frame else {
            panic!("expected an event");
        };
        assert_eq!(event.time.unwrap().as_second(), 1_793_568_200);
    }

    #[test]
    fn notices_and_other_kinds_are_ignored() {
        let frame = Frame::parse(
            r#"{"$type":"message","payload":{
                "$type":"network.bsky.jetstream.subscribeEvents#info",
                "name":"FutureCursor"}}"#,
        )
        .unwrap();
        assert_eq!(frame, Frame::Ignored);
    }

    #[test]
    fn error_frames_are_reported() {
        let frame =
            Frame::parse(r#"{"$type":"error","error":"ConsumerTooSlow","message":"m"}"#).unwrap();
        assert_eq!(frame, Frame::Failed("ConsumerTooSlow".to_owned()));
    }
}
