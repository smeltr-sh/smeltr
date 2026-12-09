//! Amazon Resource Names, which name what an AWS service holds.

/// The parts of an ARN, `arn:partition:service:region:account:resource`, that a caller reads.
pub(crate) struct Arn<'a> {
    pub(crate) service: &'a str,
    /// Empty when the resource belongs to no single region.
    pub(crate) region: &'a str,
    pub(crate) account: &'a str,
    /// The rest, which may hold `:` and `/` of its own.
    pub(crate) resource: &'a str,
}

impl<'a> Arn<'a> {
    /// The parts of `text`, or `None` when `text` is not an ARN.
    pub(crate) fn read(text: &'a str) -> Option<Arn<'a>> {
        let parts: Vec<&str> = text.splitn(6, ':').collect();
        let ["arn", _partition, service, region, account, resource] = parts[..] else {
            return None;
        };
        Some(Arn {
            service,
            region,
            account,
            resource,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_arn_is_read_into_its_parts() {
        let arn = Arn::read("arn:aws:rolesanywhere:us-east-1:123456789012:alias/trust-anchor/ca").unwrap();
        assert_eq!(
            (arn.service, arn.region, arn.account, arn.resource),
            ("rolesanywhere", "us-east-1", "123456789012", "alias/trust-anchor/ca")
        );
        let arn = Arn::read("arn:aws:logs:us-east-1:1:log-group:app:*").unwrap();
        assert_eq!(arn.resource, "log-group:app:*");
        assert_eq!(Arn::read("arn:aws:iam::1:role/writer").unwrap().region, "");
        for bad in ["", "ta-1", "arn:aws:iam::1", "urn:aws:iam::1:role/writer"] {
            assert!(Arn::read(bad).is_none(), "{bad:?}");
        }
    }
}
