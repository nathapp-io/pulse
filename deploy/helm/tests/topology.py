"""Offline assertions on split deployments: viewer-only and prober-only releases."""
import base64
from pathlib import Path
import subprocess
import unittest

import yaml

CHART = Path(__file__).resolve().parents[1] / "pulse"
EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
REMOTE = "https://pulse.example.com/api/v1/ingest"


def render(values=None, values_file=None):
    args = ["helm", "template", "test", str(CHART)]
    if values_file:
        args += ["-f", str(values_file)]
    args += ["-f", "-"]
    return subprocess.run(args, input=yaml.safe_dump(values or {}),
                          text=True, capture_output=True)


def component(doc):
    return doc["metadata"].get("labels", {}).get("app.kubernetes.io/component")


class Topology(unittest.TestCase):
    def manifests(self, values=None, values_file=None):
        result = render(values, values_file)
        self.assertEqual(result.returncode, 0, result.stderr)
        return [d for d in yaml.safe_load_all(result.stdout) if d]

    def refuses(self, values, fragment):
        result = render(values)
        self.assertNotEqual(result.returncode, 0, "chart rendered but should refuse")
        self.assertIn(fragment, result.stderr)

    def kinds(self, docs):
        return {(d["kind"], d["metadata"]["name"]) for d in docs}

    def prober_config(self, docs):
        cm = next(d for d in docs if d["kind"] == "ConfigMap")
        return yaml.safe_load(cm["data"]["config.yaml"])

    # ------------------------------------------------------------ defaults

    def test_default_renders_both(self):
        docs = self.manifests()
        deployments = {component(d) for d in docs if d["kind"] == "Deployment"}
        self.assertEqual(deployments, {"viewer", "prober"})
        url = self.prober_config(docs)["viewer"]["url"]
        self.assertEqual(url, "http://test-pulse-viewer:8080/api/v1/ingest")

    def test_both_disabled_refuses(self):
        self.refuses({"viewer": {"enabled": False}, "prober": {"enabled": False}},
                     "nothing to deploy")

    # ------------------------------------------------------------ viewer-only

    def test_viewer_only_has_no_prober_objects(self):
        docs = self.manifests({"prober": {"enabled": False}})
        names = {n for _, n in self.kinds(docs)}
        self.assertFalse(any(n.endswith("-prober") for n in names), names)
        self.assertNotIn("ConfigMap", {d["kind"] for d in docs})
        viewer = next(d for d in docs if d["kind"] == "Deployment")
        env = {e["name"]: e for e in viewer["spec"]["template"]["spec"]["containers"][0]["env"]}
        self.assertEqual(env["PULSE_EXPECTED_PROBERS"]["value"], "")

    def test_viewer_only_keeps_explicit_expected_probers(self):
        docs = self.manifests({"prober": {"enabled": False},
                               "viewer": {"expectedProbers": ["prober-edge"]}})
        viewer = next(d for d in docs if d["kind"] == "Deployment")
        env = {e["name"]: e for e in viewer["spec"]["template"]["spec"]["containers"][0]["env"]}
        self.assertEqual(env["PULSE_EXPECTED_PROBERS"]["value"], "prober-edge")

    def test_viewer_only_allows_bound_tokens_without_prober_secret(self):
        docs = self.manifests({"prober": {"enabled": False},
                               "viewer": {"ingest": {"tokens": "prober-edge=tok"}}})
        secrets = {d["metadata"]["name"]: d for d in docs if d["kind"] == "Secret"}
        self.assertIn("PULSE_INGEST_TOKENS", secrets["test-pulse-viewer"]["data"])

    # ------------------------------------------------------------ prober-only

    def prober_only(self, **ingest):
        return {"viewer": {"enabled": False, "ingest": ingest},
                "prober": {"viewerUrl": REMOTE}}

    def test_prober_only_has_no_viewer_objects(self):
        docs = self.manifests(self.prober_only(existingSecret="edge-ingest"))
        kinds = self.kinds(docs)
        self.assertEqual({component(d) for d in docs if d["kind"] == "Deployment"}, {"prober"})
        for kind in ("Service", "PersistentVolumeClaim", "Ingress"):
            self.assertNotIn(kind, {k for k, _ in kinds})
        self.assertNotIn("test-pulse-auth", {n for _, n in kinds})
        self.assertNotIn("test-pulse-viewer", {n for k, n in kinds if k == "NetworkPolicy"})
        self.assertNotIn("Secret", {k for k, _ in kinds})

    def test_prober_only_pushes_to_remote_viewer(self):
        docs = self.manifests(self.prober_only(existingSecret="edge-ingest"))
        self.assertEqual(self.prober_config(docs)["viewer"]["url"], REMOTE)
        prober = next(d for d in docs if d["kind"] == "Deployment")
        env = prober["spec"]["template"]["spec"]["containers"][0]["env"]
        ref = env[0]["valueFrom"]["secretKeyRef"]
        self.assertEqual((ref["name"], ref["key"]), ("edge-ingest", "PULSE_INGEST_TOKEN"))

    def test_prober_only_with_inline_token_creates_secret(self):
        docs = self.manifests(self.prober_only(token="s3cret"))
        secrets = [d for d in docs if d["kind"] == "Secret"]
        self.assertEqual(len(secrets), 1)
        data = secrets[0]["data"]
        self.assertEqual(set(data), {"PULSE_INGEST_TOKEN"})
        self.assertEqual(base64.b64decode(data["PULSE_INGEST_TOKEN"]).decode(), "s3cret")

    def test_prober_only_ignores_viewer_side_token_modes(self):
        docs = self.manifests(self.prober_only(existingSecret="edge-ingest",
                                               tokens="a=b",
                                               existingTokensSecret="viewer-tokens"))
        self.assertEqual({component(d) for d in docs if d["kind"] == "Deployment"}, {"prober"})

    def test_prober_only_requires_viewer_url(self):
        values = self.prober_only(existingSecret="edge-ingest")
        values["prober"] = {}
        self.refuses(values, "prober.viewerUrl")

    def test_prober_only_with_own_configmap_needs_no_viewer_url(self):
        values = self.prober_only(existingSecret="edge-ingest")
        values["prober"] = {"existingConfigMap": "edge-config"}
        docs = self.manifests(values)
        self.assertNotIn("ConfigMap", {d["kind"] for d in docs})
        prober = next(d for d in docs if d["kind"] == "Deployment")
        volume = prober["spec"]["template"]["spec"]["volumes"][0]
        self.assertEqual(volume["configMap"]["name"], "edge-config")

    def test_prober_only_requires_a_known_token(self):
        self.refuses(self.prober_only(), "viewer.ingest.existingSecret")

    def test_prober_only_ignores_ingress(self):
        values = self.prober_only(existingSecret="edge-ingest")
        values["ingress"] = {"enabled": True}
        docs = self.manifests(values)
        self.assertNotIn("Ingress", {d["kind"] for d in docs})

    # ------------------------------------------------------------ shipped examples

    def test_examples_render(self):
        for path in sorted(EXAMPLES.glob("values-*.yaml")):
            with self.subTest(example=path.name):
                self.manifests(values_file=path)


if __name__ == "__main__":
    unittest.main()
