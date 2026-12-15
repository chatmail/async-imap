//! Adds support for the IMAP LIST-STATUS extension specificed in [RFC
//! 5819](https://tools.ietf.org/html/rfc5819).

use crate::client::{Session, validate_str};
use crate::error::Result;
use crate::parse::{filter, handle_unilateral};
use crate::types::{Mailbox, Name, ResponseData, UnsolicitedResponse};
use async_channel as channel;
use futures_util::{Stream, StreamExt, TryStreamExt, io};
use imap_proto::{MailboxDatum, MailboxListData, RequestId, Response, StatusAttribute};
use std::fmt;

#[cfg(feature = "runtime-async-std")]
use async_std::io::{Read, Write};
#[cfg(feature = "runtime-tokio")]
use tokio::io::{AsyncRead as Read, AsyncWrite as Write};

/// A wrapper for one or more [`Name`] responses paired with optional [`Mailbox`] responses.
///
/// This structure represents responses to a LIST-STATUS command, as implemented in
/// [`Session::list_status`]. See [RFC 5819, section 2](https://tools.ietf.org/html/rfc5819.html#section-2).
pub struct ExtendedName {
    /// The [Name] as returned for regular LIST command.
    pub name: Name,
    /// The optional status response.
    pub status: Option<Mailbox>,
}

pub(crate) async fn parse_ext_names<T: Stream<Item = io::Result<ResponseData>> + Unpin + Send>(
    stream: &mut T,
    unsolicited: channel::Sender<UnsolicitedResponse>,
    command_tag: RequestId,
) -> Result<Vec<ExtendedName>> {
    let mut names = Vec::new();
    let mut current_name: Option<Name> = None;
    let mut current_mailbox: Option<Mailbox> = None;

    while let Some(resp) = stream
        .take_while(|res| filter(res, &command_tag))
        .try_next()
        .await?
    {
        match resp.parsed() {
            Response::MailboxData(MailboxDatum::List(MailboxListData { .. })) => {
                if let Some(cur_name) = current_name {
                    names.push(ExtendedName {
                        name: cur_name,
                        status: current_mailbox,
                    });
                    current_mailbox = None;
                }
                current_name = Some(Name::from_mailbox_data(resp));
            }
            Response::MailboxData(MailboxDatum::Status { mailbox: _, status }) => {
                let mut mb = Mailbox::default();
                for attr in status {
                    match attr {
                        StatusAttribute::HighestModSeq(v) => mb.highest_modseq = Some(*v),
                        StatusAttribute::Messages(v) => mb.exists = *v,
                        StatusAttribute::Recent(v) => mb.recent = *v,
                        StatusAttribute::UidNext(v) => mb.uid_next = Some(*v),
                        StatusAttribute::UidValidity(v) => mb.uid_validity = Some(*v),
                        StatusAttribute::Unseen(v) => mb.unseen = Some(*v),
                        _ => {} // needed because StatusAttribute is #[non_exhaustive]
                    }
                }
                current_mailbox = Some(mb);
            }
            _ => {
                handle_unilateral(resp, unsolicited.clone());
            }
        }
    }
    if let Some(cur_name) = current_name {
        names.push(ExtendedName {
            name: cur_name,
            status: current_mailbox,
        });
    }
    Ok(names)
}

impl<T: Read + Write + Unpin + fmt::Debug + Send> Session<T> {
    /// The [extended `LIST` command](https://tools.ietf.org/html/rfc5819.html#section-2) returns
    /// a subset of names from the complete set of all names available to the client. Each name
    /// _should_ be paired with a STATUS response, though the server _may_ drop it if it encounters
    /// problems looking up the required information.
    ///
    /// This version of the command is also often referred to as `LIST-STATUS` command, as that is
    /// the name of the extension and it is a combination of the two.
    ///
    /// The `reference_name` and `mailbox_pattern` arguments have the same semantics as they do in
    /// [`Session::list`].
    ///
    /// The `data_items` argument has the same semantics as it does in [`Session::status`].
    pub async fn list_status(
        &mut self,
        reference_name: Option<&str>,
        mailbox_pattern: Option<&str>,
        data_items: &str,
    ) -> Result<Vec<ExtendedName>> {
        let id = self
            .run_command(&format!(
                "LIST {} {} RETURN (STATUS {})",
                validate_str(reference_name.unwrap_or(""))?,
                validate_str(mailbox_pattern.unwrap_or("\"\""))?,
                data_items
            ))
            .await?;

        let extnames = parse_ext_names(
            &mut self.conn.stream,
            self.unsolicited_responses_tx.clone(),
            id,
        )
        .await?;
        Ok(extnames)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_channel::bounded;
    use bytes::Bytes;
    use imap_proto::NameAttribute;

    fn input_stream(data: &[&str]) -> Vec<io::Result<ResponseData>> {
        data.iter()
            .map(|line| {
                let block = Bytes::copy_from_slice(line.as_bytes());
                ResponseData::try_new(block, |bytes| -> io::Result<_> {
                    let (remaining, response) = imap_proto::Response::parse(bytes).unwrap();
                    assert_eq!(remaining.len(), 0);
                    Ok(response)
                })
            })
            .collect()
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_list_status_test() {
        let (send, recv) = bounded(10);
        let responses = input_stream(&[
            "* LIST () \".\" foo\r\n",
            "* STATUS foo (HIGHESTMODSEQ 122)\r\n",
            "* LIST () \".\" foo.bar\r\n",
            "* STATUS foo.bar (HIGHESTMODSEQ 132)\r\n",
            "* LIST (\\UnMarked) \".\" feeds\r\n",
            "* LIST () \".\" feeds.test\r\n",
            "* STATUS feeds.test (HIGHESTMODSEQ 757)\r\n",
        ]);
        let mut stream = async_std::stream::from_iter(responses);

        let id = RequestId("a".into());
        let fetches = parse_ext_names(&mut stream, send, id).await.unwrap();
        assert!(recv.try_recv().is_err());
        assert!(!fetches.is_empty());
        assert_eq!(fetches.len(), 4);
        let ext_name = fetches.get(0).unwrap();
        assert_eq!(ext_name.name.name(), "foo");
        assert!(ext_name.status.is_some());
        assert_eq!(ext_name.status.as_ref().unwrap().highest_modseq, Some(122));
        let ext_name = fetches.get(1).unwrap();
        assert_eq!(ext_name.name.name(), "foo.bar");
        assert!(ext_name.status.is_some());
        assert_eq!(ext_name.status.as_ref().unwrap().highest_modseq, Some(132));
        let ext_name = fetches.get(2).unwrap();
        assert_eq!(ext_name.name.name(), "feeds");
        assert_eq!(ext_name.name.attributes().len(), 1);
        assert_eq!(
            ext_name.name.attributes().get(0).unwrap(),
            &NameAttribute::Unmarked
        );
        assert!(ext_name.status.is_none());
        let ext_name = fetches.get(3).unwrap();
        assert_eq!(ext_name.name.name(), "feeds.test");
        assert!(ext_name.status.is_some());
        assert_eq!(ext_name.status.as_ref().unwrap().highest_modseq, Some(757));
    }
}
