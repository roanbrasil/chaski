//! The CLI and the Rust client against a broker behind a TLS proxy.
#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;

use chaski_client::{ChaskiClient, ConnectOptions};
use common::{TOKEN, chaski, start};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::aws_lc_rs::default_provider;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;

struct Authority {
    pem: String,
    issuer: Issuer<'static, KeyPair>,
}

impl Authority {
    fn new() -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let pem = params.self_signed(&key).unwrap().pem();
        let issuer = Issuer::new(params, key);
        Self { pem, issuer }
    }

    /// Terminates TLS for `host` and passes the bytes on. Returns the port.
    async fn proxy(&self, host: &str, protocol: &str, target: &str) -> u16 {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new(vec![host.to_owned()]).unwrap();
        let certificate = params.signed_by(&key, &self.issuer).unwrap();
        let key = PrivateKeyDer::Pkcs8(key.serialize_der().into());
        let mut config = ServerConfig::builder_with_provider(Arc::new(default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certificate.der().clone()], key)
            .unwrap();
        config.alpn_protocols = vec![protocol.as_bytes().to_vec()];
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let target = target.to_owned();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let (acceptor, target) = (acceptor.clone(), target.clone());
                tokio::spawn(async move {
                    if let Ok(mut outside) = acceptor.accept(stream).await {
                        let mut inside = TcpStream::connect(target).await.unwrap();
                        let _ = tokio::io::copy_bidirectional(&mut outside, &mut inside).await;
                    }
                });
            }
        });
        port
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn https_addresses_check_the_certificate() {
    let dir = tempfile::tempdir().unwrap();
    let broker = start(dir.path());
    let (known, other) = (Authority::new(), Authority::new());
    let grpc = known.proxy("localhost", "h2", &broker.grpc).await;
    let http = known.proxy("localhost", "http/1.1", &broker.http).await;
    let wrong_grpc = known.proxy("elsewhere.test", "h2", &broker.grpc).await;
    let wrong_http = known
        .proxy("elsewhere.test", "http/1.1", &broker.http)
        .await;
    let file = |name: &str, content: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, content).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let known_file = file("known.pem", &known.pem);
    let other_file = file("other.pem", &other.pem);
    let empty_file = file("empty.pem", "no certificate\n");

    let run = |grpc: u16, http: u16, env: (&str, &str)| {
        [["streams", "list"], ["schedule", "list"]].map(|args| {
            let out = chaski()
                .args(args)
                .env_remove("SSL_CERT_DIR")
                // The system does not know the authority, unless `env` says so.
                .env("SSL_CERT_FILE", &other_file)
                .env("CHASKI_TOKEN", TOKEN)
                .env("CHASKI_ENDPOINT", format!("https://localhost:{grpc}"))
                .env("CHASKI_HTTP_ENDPOINT", format!("https://localhost:{http}"))
                .env(env.0, env.1)
                .output()
                .unwrap();
            let error = String::from_utf8(out.stderr).unwrap();
            (out.status.success(), error)
        })
    };
    let accepted = [
        ("CHASKI_CA_FILE", &known_file),
        ("SSL_CERT_FILE", &known_file),
    ];
    for (name, path) in accepted {
        for (ok, error) in run(grpc, http, (name, path)) {
            assert!(ok, "{name}: {error}");
        }
    }
    // An unknown authority, and a certificate for another host.
    for (ok, error) in run(grpc, http, ("CHASKI_CA_FILE", &other_file))
        .into_iter()
        .chain(run(grpc, http, ("SSL_CERT_FILE", &other_file)))
        .chain(run(wrong_grpc, wrong_http, ("CHASKI_CA_FILE", &known_file)))
    {
        assert!(!ok && error.contains("certificate"), "{error}");
    }
    for (ok, error) in run(grpc, http, ("CHASKI_CA_FILE", &empty_file)) {
        assert!(!ok && error.contains("has no PEM certificate"), "{error}");
    }

    let options = ConnectOptions {
        token: Some(TOKEN.to_owned()),
        ca_certificates: Some(known.pem.into_bytes()),
    };
    assert!(!format!("{options:?}").contains(TOKEN));
    let address = format!("https://localhost:{grpc}");
    let mut client = ChaskiClient::connect_with(address, options.clone())
        .await
        .unwrap();
    client.list_streams("default").await.unwrap();
    // Plain HTTP must not look protected.
    let plain = format!("http://{}", broker.grpc);
    assert!(ChaskiClient::connect_with(plain, options).await.is_err());
}
