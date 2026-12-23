//! Warnings about certificates that expire.

use std::{collections::BTreeMap, fmt::Write};

use chrono::{DateTime, Utc};
use md5::{Digest, Md5};
use temporal_common::{clock, go::Duration};
use x509_parser::{extensions::GeneralName, prelude::*};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpiringCertificate {
    pub is_ca: bool,
    pub dns_names: Vec<String>,
    pub expiration: DateTime<Utc>,
}

/// Certificates by the MD5 sum that identifies them in logs.
#[derive(Debug)]
pub struct Expirations {
    now: DateTime<Utc>,
    until: DateTime<Utc>,
    pub expiring: BTreeMap<[u8; 16], ExpiringCertificate>,
    pub expired: BTreeMap<[u8; 16], ExpiringCertificate>,
}

impl Expirations {
    pub(super) fn new(now: DateTime<Utc>, window: Duration) -> Self {
        Self {
            now,
            until: clock::add(now, window),
            expiring: BTreeMap::new(),
            expired: BTreeMap::new(),
        }
    }

    pub(super) fn check(&mut self, der: &[u8]) -> Result<(), String> {
        let (_, certificate) = X509Certificate::from_der(der).map_err(|e| e.to_string())?;
        let not_after = certificate.validity().not_after.timestamp();
        // A time that chrono cannot represent is far away.
        let Some(expiration) = DateTime::from_timestamp(not_after, 0) else {
            return Ok(());
        };
        if expiration >= self.until {
            return Ok(());
        }
        let names = certificate
            .subject_alternative_name()
            .ok()
            .flatten()
            .map(|names| &names.value.general_names);
        let record = ExpiringCertificate {
            is_ca: certificate.is_ca(),
            dns_names: names
                .into_iter()
                .flatten()
                .filter_map(|name| match name {
                    GeneralName::DNSName(name) => Some((*name).to_owned()),
                    _ => None,
                })
                .collect(),
            expiration,
        };
        let group = if expiration < self.now {
            &mut self.expired
        } else {
            &mut self.expiring
        };
        group.insert(Md5::digest(der).into(), record);
        Ok(())
    }

    /// Logs every certificate, as an error if it has expired or will before `error_time`.
    pub(super) fn log(&self, error_time: DateTime<Utc>) {
        for (thumbprint, certificate) in &self.expired {
            tracing::error!("{}", describe(thumbprint, certificate, "has expired"));
        }
        for (thumbprint, certificate) in &self.expiring {
            let message = describe(thumbprint, certificate, "will expire");
            if certificate.expiration < error_time {
                tracing::error!("{message}");
            } else {
                tracing::warn!("{message}");
            }
        }
    }
}

fn describe(thumbprint: &[u8; 16], certificate: &ExpiringCertificate, verb: &str) -> String {
    let mut out = "certificate with thumbprint=".to_owned();
    for byte in thumbprint {
        let _ = write!(out, "{byte:02x}");
    }
    let _ = write!(
        out,
        " {verb} on {}, IsCA={}, DNS=[{}]",
        certificate.expiration.format("%Y-%m-%d %H:%M:%S +0000 UTC"),
        certificate.is_ca,
        certificate.dns_names.join(" ")
    );
    out
}

#[cfg(test)]
mod tests {
    use rcgen::{CertificateParams, KeyPair, date_time_ymd};

    use super::*;

    #[test]
    fn finds_and_describes() {
        let mut params = CertificateParams::new(["a.test".into(), "b.test".into()]).unwrap();
        params.not_after = date_time_ymd(2030, 1, 2);
        let certificate = params.self_signed(&KeyPair::generate().unwrap()).unwrap();
        let check = |now: &str, window| {
            let mut out = Expirations::new(now.parse().unwrap(), window);
            out.check(certificate.der()).unwrap();
            (out.expiring.len(), out.expired.len(), out)
        };
        let day = Duration::from_hours(24);
        assert!(matches!(check("2029-12-01T00:00:00Z", day), (0, 0, _)));
        assert!(matches!(check("2030-02-01T00:00:00Z", day), (0, 1, _)));
        let (1, 0, out) = check("2030-01-01T12:00:00Z", day) else {
            panic!("not expiring");
        };
        let (thumbprint, certificate) = out.expiring.first_key_value().unwrap();
        let text = describe(thumbprint, certificate, "will expire");
        assert!(
            text.ends_with(
                " will expire on 2030-01-02 00:00:00 +0000 UTC, IsCA=false, DNS=[a.test b.test]"
            ),
            "{text}"
        );
    }
}
