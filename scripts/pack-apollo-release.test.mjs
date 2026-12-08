import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash, generateKeyPairSync, randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { buildReleaseEnvelope, packApolloRelease, verifyReleaseEnvelope } from "./pack-apollo-release.mjs";

const script = fileURLToPath(new URL("./pack-apollo-release.mjs", import.meta.url));
const image = `example.invalid/mdn-agents@sha256:${"ab".repeat(32)}`;

function fixture(t) {
  const root = mkdtempSync(join(tmpdir(), "mdn-agents-apollo-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  writeFileSync(join(root, "README.md"), "Synthetic Agents release\n");
  mkdirSync(join(root, "packs", "example"), { recursive: true });
  writeFileSync(join(root, "packs", "example", "package.yaml"), "id: example\n");
  return root;
}

test("invalid CLI and environment channels preserve the previous catalog", (t) => {
  const root = fixture(t);
  const out = join(root, "out");
  mkdirSync(out);
  const catalog = join(out, "release-catalog.json");
  writeFileSync(catalog, "previous catalog\n");
  for (const args of [["--channel", "canary"], ["--channel", "stable"], ["--channel", ""], []]) {
    const result = spawnSync(process.execPath, [script, "--out-dir", out, "--version", "1.2.3", ...args], {
      cwd: root, env: { APOLLO_RELEASE_CHANNEL: "unsupported" }, encoding: "utf8",
    });
    assert.equal(result.status, 1);
    assert.match(result.stderr, /Invalid Apollo release channel/);
    assert.equal(readFileSync(catalog, "utf8"), "previous catalog\n");
  }
  assert.throws(() => buildReleaseEnvelope({ archiveDigest: "a".repeat(64), channel: "stable" }), /channel/);
});

async function verifyHubRegistration(outDir, catalog, channel, publicKey) {
  const hubModule = pathToFileURL(resolve(process.env.MDN_APOLLO_DIR, "hub.mjs"));
  const { createApolloHubServer } = await import(hubModule.href);
  const token = randomUUID();
  const artifacts = join(outDir, "hub-artifacts");
  mkdirSync(artifacts);
  const hub = createApolloHubServer({
    dbPath: join(outDir, "hub.sqlite"),
    artifactDir: artifacts,
    artifactRedirectBaseUrl: null,
    operatorToken: token,
    publisherPublicKeys: publicKey,
    requireSignature: true,
  });
  try {
    const { port } = await hub.start(0, "127.0.0.1");
    const base = `http://127.0.0.1:${port}`;
    const headers = { authorization: `Bearer ${token}` };
    for (const release of catalog.releases) {
      const put = await fetch(base + release.artifactUploadPath, {
        method: "PUT", headers, body: readFileSync(join(outDir, release.archiveFile)),
      });
      assert.ok(put.ok, await put.text());
      const registered = await fetch(base + "/api/v1/releases", {
        method: "POST",
        headers: { ...headers, "content-type": "application/json" },
        body: JSON.stringify(release.hubRegistration),
      });
      assert.equal(registered.status, 201, await registered.text());
    }
    const readback = await fetch(base + "/api/v1/releases?channel=" + channel, { headers });
    assert.equal(readback.status, 200);
    const rows = await readback.json();
    assert.equal(rows.length, 2);
    for (const release of catalog.releases) {
      const row = rows.find((item) => item.solution === release.solution);
      assert.ok(row?.signed);
      assert.equal(row.archiveDigest, release.archiveDigest);
      assert.equal(row.channel, channel);
      assert.deepEqual(row.signature, release.signatureEnvelope);
    }
  } finally {
    await hub.close();
  }
}

test("each Hub channel is bound to the signed Agents and Pack archives", async (t) => {
  const root = fixture(t);
  const { privateKey, publicKey } = generateKeyPairSync("ed25519", {
    privateKeyEncoding: { type: "pkcs8", format: "pem" },
    publicKeyEncoding: { type: "spki", format: "pem" },
  });
  for (const [index, channel] of ["dev", "rc", "release"].entries()) {
    await t.test(channel, async (ct) => {
      const version = `1.2.${index}`;
      const outDir = join(root, channel);
      // Omit the programmatic channel on dev to exercise the default.
      await packApolloRelease({
        repoRoot: root, outDir, version, channel: index ? channel : undefined,
        ociImage: image, signingKeyPem: privateKey,
      });
      const catalog = JSON.parse(readFileSync(join(outDir, "release-catalog.json"), "utf8"));
      assert.equal(catalog.releases.length, 2);
      for (const [i, release] of catalog.releases.entries()) {
        const { hubRegistration: record, signatureEnvelope } = release;
        const expected = i === 0
          ? { solution: "mdn-agents", kind: "agent", dependencies: {}, compatibility: null }
          : { solution: "mdn-agents-packs", kind: "agent-pack", dependencies: { "mdn-agents": `^${version}` }, compatibility: { agents: ">=1.2.0" } };
        for (const [field, value] of Object.entries({ ...expected, channel, solutionVersion: version, migration: { mode: "online", reversible: true } })) {
          assert.deepEqual(record[field], value);
          assert.deepEqual(signatureEnvelope[field], value);
        }
        assert.equal(record.ociImage, i === 0 ? image : undefined);
        assert.equal(signatureEnvelope.ociImage, record.ociImage);
        assert.deepEqual(record.signatureEnvelope, signatureEnvelope);
        const archive = readFileSync(join(outDir, release.archiveFile));
        const digest = createHash("sha256").update(archive).digest("hex");
        assert.equal(record.archiveDigest, digest);
        assert.equal(signatureEnvelope.archiveDigest, digest);
        assert.equal(verifyReleaseEnvelope(signatureEnvelope, publicKey).valid, true);
      }
      await ct.test("register and read back on the real loopback Hub", {
        skip: process.env.MDN_APOLLO_DIR ? false : "Set MDN_APOLLO_DIR to an Apollo checkout for cross-repo registration.",
      }, async () => {
        await verifyHubRegistration(outDir, catalog, channel, publicKey);
      });
    });
  }
});

test("explicit foundryCompat binds compatibility.foundry on the agent artifact", async (t) => {
  const root = fixture(t);
  const outDir = join(root, "colocated");
  await packApolloRelease({
    repoRoot: root,
    outDir,
    version: "0.2.1",
    channel: "release",
    foundryCompat: ">=0.17.1",
  });
  const catalog = JSON.parse(readFileSync(join(outDir, "release-catalog.json"), "utf8"));
  const agent = catalog.releases.find((r) => r.solution === "mdn-agents");
  assert.deepEqual(agent.compatibility, { foundry: ">=0.17.1" });
  assert.deepEqual(agent.hubRegistration.compatibility, { foundry: ">=0.17.1" });
  assert.deepEqual(agent.signatureEnvelope.compatibility, { foundry: ">=0.17.1" });
});
