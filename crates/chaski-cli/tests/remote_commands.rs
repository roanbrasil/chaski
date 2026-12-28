//! Remote commands against a broker that requires a credential.
#![allow(clippy::unwrap_used)]

use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const TOKEN: &str = "an-administrator-token-of-the-tests-0123456789";

struct Broker {
    process: Child,
    http: String,
    grpc: String,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn chaski() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_chaski"));
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("CHASKI_")) {
        command.env_remove(name);
    }
    command
}

fn start(dir: &Path) -> Broker {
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

#[test]
fn commands_send_the_credential_and_report_refusals() {
    let dir = tempfile::tempdir().unwrap();
    let broker = start(dir.path());
    let file = dir.path().join("token");
    std::fs::write(&file, format!("{TOKEN}\n")).unwrap();
    let run = |args: &[&str], env: &[(&str, &str)]| {
        let out = chaski()
            .args(args)
            .env("CHASKI_ENDPOINT", format!("http://{}", broker.grpc))
            .env("CHASKI_HTTP_ENDPOINT", format!("http://{}", broker.http))
            .envs(env.iter().copied())
            .output()
            .unwrap();
        let [stdout, stderr] = [out.stdout, out.stderr].map(|o| String::from_utf8(o).unwrap());
        for text in [&stdout, &stderr] {
            assert!(!text.contains(TOKEN), "{args:?} shows the token");
        }
        (out.status.success(), stdout, stderr)
    };
    let value = [("CHASKI_TOKEN", TOKEN)];
    let path = [("CHASKI_TOKEN_FILE", file.to_str().unwrap())];
    let grpc = ["streams", "list"];
    let http = ["schedule", "list"];

    // Without a valid credential, both protocols say what is missing.
    for args in [grpc, http] {
        for (env, hint) in [
            (&[][..], "CHASKI_TOKEN_FILE"),
            (&[("CHASKI_TOKEN", "wrong")], "credential"),
        ] {
            let (ok, stdout, stderr) = run(&args, env);
            assert!(!ok && stdout.is_empty(), "{args:?}: {stdout}");
            assert!(stderr.contains(hint), "{args:?}: {stderr}");
        }
        for env in [&value, &path] {
            let (ok, _, stderr) = run(&args, env);
            assert!(ok, "{args:?}: {stderr}");
        }
        let (ok, _, stderr) = run(&args, &[value[0], path[0]]);
        assert!(!ok && stderr.contains("not both"), "{stderr}");
    }
    let flag = ["--token-file", file.to_str().unwrap()];
    assert!(run(&["streams", "create", "jobs", flag[0], flag[1]], &[]).0);
    assert!(run(&["query", "jobs", flag[0], flag[1]], &[]).0);

    // A refused command fails, and its answer goes to the error output.
    for args in [
        &["query", "missing"][..],
        &["replay", "diff", "missing", "missing-too"],
        &["schedule", "pause", "missing"],
        &["window", "delete", "missing"],
        &["gather", "get", "missing"],
        &["webhook", "create", "jobs", "not a url"],
        &["snapshot", "export", "missing"],
        &["schema", "get", "missing"],
    ] {
        let (ok, stdout, stderr) = run(args, &value);
        assert!(!ok && stdout.is_empty(), "{args:?} passed: {stdout}");
        assert!(
            stderr.contains("the broker answered 4"),
            "{args:?}: {stderr}"
        );
    }
    let damaged = dir.path().join("damaged.ndjson");
    std::fs::write(&damaged, "no event\n").unwrap();
    let restore = ["snapshot", "restore", "jobs", "--file"];
    let (ok, stdout, stderr) = run(
        &[&restore[..], &[damaged.to_str().unwrap()]].concat(),
        &value,
    );
    assert!(!ok && stdout.contains("\"failed\": 1"), "{stdout}");
    assert!(stderr.contains("1 events were not restored"), "{stderr}");
}
