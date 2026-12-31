//! A real broker with a credential, and the CLI without the settings of the caller.

use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub(crate) const TOKEN: &str = "an-administrator-token-of-the-tests-0123456789";

pub(crate) struct Broker {
    process: Child,
    pub(crate) http: String,
    pub(crate) grpc: String,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

pub(crate) fn chaski() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_chaski"));
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("CHASKI_")) {
        command.env_remove(name);
    }
    command
}

pub(crate) fn start(dir: &Path) -> Broker {
    let listeners = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
    let [http, grpc] = listeners.map(|l| l.local_addr().unwrap().to_string());
    let process = chaski()
        .args(["server", "--http-addr", &http, "--grpc-addr", &grpc])
        .arg("--data-dir")
        .arg(dir.join("data"))
        .env("CHASKI_STREAM_ADMIN_TOKEN", TOKEN)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut broker = Broker {
        process,
        http,
        grpc,
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    while [&broker.http, &broker.grpc]
        .iter()
        .any(|addr| TcpStream::connect(addr).is_err())
    {
        assert_eq!(broker.process.try_wait().unwrap(), None, "broker ended");
        assert!(Instant::now() < deadline, "broker did not start");
        std::thread::sleep(Duration::from_millis(50));
    }
    broker
}
