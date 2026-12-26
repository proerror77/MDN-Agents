use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{self, Read};
use std::path::Path;

type Result<T> = std::result::Result<T, &'static str>;
type Matrix = Vec<Vec<f32>>;
const MAX_BUNDLE: usize = 32 * 1024 * 1024;
const MAX_FEATURES: usize = 4096;
const MAX_CLASSES: usize = 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Manifest {
    version: u32,
    org_id: String,
    app_id: String,
    base_digest: String,
    tokenizer_digest: String,
    engine_digest: String,
    quantization: String,
    adapters: Vec<Binding>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Binding {
    task: String,
    file: String,
    digest: String,
    base_digest: String,
    dataset_digest: String,
    evaluation_digest: String,
    authorization_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Base {
    weights: Matrix,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tokenizer {
    tokens: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Adapter {
    task: String,
    base_digest: String,
    labels: Vec<String>,
    a: Matrix,
    b: Matrix,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    id: String,
    org_id: String,
    app_id: String,
    task: String,
    text: String,
    adapter_digest: String,
}

pub struct Model {
    org_id: String,
    app_id: String,
    release: String,
    base_digest: String,
    base: Base,
    tokenizer: Tokenizer,
    adapters: HashMap<String, (String, Adapter)>,
}

fn is_digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}

fn is_name(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}

fn unique_names(items: &[String], limit: usize) -> bool {
    let mut seen = HashSet::new();
    !items.is_empty()
        && items.len() <= limit
        && items
            .iter()
            .all(|s| !s.is_empty() && s.len() <= 512 && seen.insert(s))
}

fn shape(matrix: &Matrix, rows: usize, cols: usize) -> bool {
    matrix.len() == rows
        && matrix
            .iter()
            .all(|row| row.len() == cols && row.iter().all(|x| x.is_finite()))
}

// Hash and deserialize the same bytes. Never reopen a pathname for inference.
fn load<T: DeserializeOwned>(path: &Path, expected: &str, remaining: &mut usize) -> Result<T> {
    let info = fs::symlink_metadata(path).map_err(|_| "missing file")?;
    if !info.is_file() || info.len() > *remaining as u64 {
        return Err("invalid file or bundle too large");
    }
    let mut bytes = Vec::new();
    fs::File::open(path)
        .and_then(|file| file.take(*remaining as u64 + 1).read_to_end(&mut bytes))
        .map_err(|_| "unreadable file")?;
    *remaining = remaining
        .checked_sub(bytes.len())
        .ok_or("bundle too large")?;
    if format!("{:x}", Sha256::digest(&bytes)) != expected {
        return Err("digest mismatch");
    }
    serde_json::from_slice(&bytes).map_err(|_| "invalid file format")
}

fn engine_digest() -> io::Result<String> {
    #[cfg(target_os = "linux")]
    let mut file = fs::File::open("/proc/self/exe")?;
    #[cfg(not(target_os = "linux"))]
    let mut file = fs::File::open(std::env::current_exe()?)?;
    let mut hash = Sha256::new();
    io::copy(&mut file, &mut hash)?;
    Ok(format!("{:x}", hash.finalize()))
}

impl Model {
    pub fn open(dir: &Path, release: String) -> Result<Self> {
        let mut remaining = MAX_BUNDLE;
        let m: Manifest = load(&dir.join("manifest.json"), &release, &mut remaining)?;
        if m.version != 1
            || m.quantization != "f32"
            || m.org_id.trim().is_empty()
            || m.app_id.trim().is_empty()
            || !(1..=256).contains(&m.adapters.len())
        {
            return Err("invalid model manifest");
        }
        if engine_digest().map_err(|_| "cannot read engine")? != m.engine_digest {
            return Err("engine mismatch");
        }
        let base: Base = load(&dir.join("base.json"), &m.base_digest, &mut remaining)?;
        let tokenizer: Tokenizer = load(
            &dir.join("tokenizer.json"),
            &m.tokenizer_digest,
            &mut remaining,
        )?;
        let classes = base.weights.len();
        let features = tokenizer.tokens.len();
        if !unique_names(&tokenizer.tokens, MAX_FEATURES)
            || !(1..=MAX_CLASSES).contains(&classes)
            || !shape(&base.weights, classes, features)
        {
            return Err("invalid base shape");
        }
        let mut adapters = HashMap::new();
        for binding in m.adapters {
            if !is_name(&binding.task)
                || !binding.file.strip_suffix(".json").is_some_and(is_name)
                || binding.base_digest != m.base_digest
                || !is_digest(&binding.dataset_digest)
                || !is_digest(&binding.evaluation_digest)
                || binding.authorization_id.trim().is_empty()
                || adapters.contains_key(&binding.task)
            {
                return Err("invalid adapter binding");
            }
            let adapter: Adapter = load(&dir.join(binding.file), &binding.digest, &mut remaining)?;
            let rank = adapter.a.len();
            if adapter.task != binding.task
                || adapter.base_digest != m.base_digest
                || !unique_names(&adapter.labels, classes)
                || adapter.labels.len() != classes
                || !(1..=256).contains(&rank)
                || !shape(&adapter.a, rank, features)
                || !shape(&adapter.b, classes, rank)
            {
                return Err("incompatible adapter");
            }
            adapters.insert(binding.task, (binding.digest, adapter));
        }
        Ok(Self {
            org_id: m.org_id,
            app_id: m.app_id,
            release,
            base_digest: m.base_digest,
            base,
            tokenizer,
            adapters,
        })
    }

    fn classify(&self, request: &Request) -> Result<Value> {
        if request.id.trim().is_empty()
            || request.id.len() > 256
            || request.org_id != self.org_id
            || request.app_id != self.app_id
        {
            return Err("scope denied");
        }
        let (digest, adapter) = self
            .adapters
            .get(&request.task)
            .filter(|(digest, _)| *digest == request.adapter_digest)
            .ok_or("adapter denied")?;
        let input: Vec<f32> = self
            .tokenizer
            .tokens
            .iter()
            .map(|t| f32::from(request.text.contains(t)))
            .collect();
        let reduced: Vec<f32> = adapter.a.iter().map(|row| dot(row, &input)).collect();
        let mut best = (0, f32::NEG_INFINITY);
        let mut logits = Vec::with_capacity(adapter.labels.len());
        for (i, (w, b)) in self.base.weights.iter().zip(&adapter.b).enumerate() {
            let score = dot(w, &input) + dot(b, &reduced);
            if !score.is_finite() {
                return Err("nonfinite prediction");
            }
            logits.push(score);
            if score > best.1 {
                best = (i, score);
            }
        }
        Ok(
            json!({"ok":true, "id":request.id, "task":adapter.task, "logits":logits, "label":adapter.labels[best.0],
            "releaseDigest": self.release, "baseDigest":self.base_digest, "adapterDigest":digest}),
        )
    }

    pub fn answer(&self, line: &[u8]) -> Value {
        match serde_json::from_slice::<Request>(line) {
            Ok(request) => self
                .classify(&request)
                .unwrap_or_else(|error| json!({"ok":false,"id":request.id,"error":error})),
            Err(_) => json!({"ok":false,"id":null,"error":"invalid request"}),
        }
    }
}

fn dot(row: &[f32], input: &[f32]) -> f32 {
    row.iter().zip(input).map(|(a, b)| a * b).sum()
}
