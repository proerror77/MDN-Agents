use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::process::{Command, Stdio};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_mdn-private-inference");

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

struct Fixture {
    dir: TempDir,
    manifest: Value,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let save = |path: &str, body: Value| {
            let bytes = serde_json::to_vec(&body).unwrap();
            fs::write(dir.path().join(path), &bytes).unwrap();
            digest(&bytes)
        };
        let base = save("base.json", json!({"weights":[[1,0],[0,1]]}));
        let tokens = save("tokenizer.json", json!({"tokens":["red","蓝"]}));
        let adapters:Vec<_> = ["left", "right"].iter().enumerate().map(|(i,task)| {
            let file = format!("{task}.json");
            let b = if i==0 {[[2],[0]]} else {[[0],[2]]};
            let hash = save(&file, json!({"baseDigest":base,"task":task,"labels":["yes","no"],"a":[[1,0]],"b":b}));
            json!({"task":task,"file":file,"digest":hash,"baseDigest":base,"datasetDigest":digest(b"train"),
                   "evaluationDigest":digest(b"eval"),"authorizationId":"approval"})
        }).collect();
        Self {
            dir,
            manifest: json!({"version":1,"orgId":"org","appId":"app","baseDigest":base,
                  "tokenizerDigest":tokens,"quantization":"f32","engineDigest":digest(&fs::read(BIN).unwrap()),"adapters":adapters}),
        }
    }

    fn command(&self) -> Command {
        let bytes = serde_json::to_vec(&self.manifest).unwrap();
        fs::write(self.dir.path().join("manifest.json"), &bytes).unwrap();
        let mut cmd = Command::new(BIN);
        cmd.arg(self.dir.path()).arg(digest(&bytes));
        cmd
    }

    fn request(&self, id: usize) -> Value {
        let adapter = &self.manifest["adapters"][id % 2];
        json!({"id":id.to_string(),"orgId":"org","appId":"app","task":adapter["task"],"text":"red 蓝",
               "adapterDigest":adapter["digest"]})
    }

    fn send(&self, requests: Vec<Value>) -> Vec<Value> {
        let mut child = self
            .command()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let writer = std::thread::spawn(move || {
            for req in requests {
                writeln!(stdin, "{req}").unwrap();
            }
        });
        let output = child.wait_with_output().unwrap();
        writer.join().unwrap();
        assert!(output.status.success(), "{:?}", output.stderr);
        assert!(output.stderr.is_empty());
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

#[test]
fn concurrent_requests_use_only_their_bound_adapter() {
    let f = Fixture::new();
    let replies = f.send((0..128).map(|id| f.request(id)).collect());
    assert_eq!(replies.len(), 128);
    let release = digest(&serde_json::to_vec(&f.manifest).unwrap());
    let by_id: HashMap<_, _> = replies
        .iter()
        .map(|r| (r["id"].as_str().unwrap(), r))
        .collect();
    for id in 0..128 {
        let r = by_id[id.to_string().as_str()];
        assert_eq!(r["ok"], true);
        assert_eq!(r["releaseDigest"], release);
        assert_eq!(r["baseDigest"], f.manifest["baseDigest"]);
        assert_eq!(r["adapterDigest"], f.request(id)["adapterDigest"]);
        assert_eq!(r["label"], if id % 2 == 0 { "yes" } else { "no" });
        assert_eq!(
            r["logits"],
            if id % 2 == 0 {
                json!([3.0, 1.0])
            } else {
                json!([1.0, 3.0])
            }
        );
    }
}

#[test]
fn scope_errors_and_oversized_frames_do_not_route_or_poison_next_request() {
    let f = Fixture::new();
    let mut requests = vec![];
    for key in ["orgId", "appId", "task", "adapterDigest"] {
        let mut req = f.request(0);
        req[key] = if key == "adapterDigest" {
            f.request(1)[key].clone()
        } else {
            json!("other")
        };
        requests.push(req);
    }
    let mut large = f.request(1);
    large["text"] = json!("x".repeat(100000));
    requests.push(large);
    let mut tie = f.request(1);
    tie["text"] = json!("nothing");
    requests.push(tie);
    let replies = f.send(requests);
    assert_eq!(replies.len(), 6);
    assert_eq!(
        replies
            .iter()
            .filter(|v| v["ok"] == false && v.get("label").is_none())
            .count(),
        5
    );
    assert!(
        replies
            .iter()
            .any(|v| v["label"] == "yes" && v["id"] == "1")
    );
}

#[test]
fn rejects_altered_files_wrong_release_engine_base_or_task() {
    let mut f = Fixture::new();
    let original = f.manifest.clone();
    let cmd = f.command();
    fs::write(f.dir.path().join("manifest.json"), "{}").unwrap();
    let rejects = |mut cmd: Command, reason: &str| {
        let out = cmd.output().unwrap();
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains(reason));
    };
    rejects(cmd, "digest mismatch");
    f.manifest["engineDigest"] = json!(digest(b"other"));
    rejects(f.command(), "engine mismatch");
    f.manifest = original.clone();
    f.manifest["adapters"][0]["baseDigest"] = json!(digest(b"other"));
    rejects(f.command(), "invalid adapter binding");
    f.manifest = original.clone();
    f.manifest["adapters"][0]["task"] = json!("other");
    rejects(f.command(), "incompatible adapter");
    f.manifest = original.clone();
    f.manifest["adapters"][0]["file"] = json!("../left.json");
    rejects(f.command(), "invalid adapter binding");
    f.manifest = original;
    fs::write(f.dir.path().join("left.json"), b"{}").unwrap();
    rejects(f.command(), "digest mismatch");
}
