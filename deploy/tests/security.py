"""Check the effective security settings shipped by Compose and Helm."""
import json
import os
from pathlib import Path
import subprocess
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[2]
ROLES = {"prober", "viewer"}


def render(*options):
    output = subprocess.check_output(
        ["helm", "template", "test", "deploy/helm/pulse", *options], cwd=ROOT, text=True)
    return [doc for doc in yaml.safe_load_all(output) if doc]


class WorkloadSecurity(unittest.TestCase):
    def test_compose(self):
        for path in ("compose.yaml", "deploy/compose.release.yaml"):
            output = subprocess.check_output(
                ["docker", "compose", "-f", path, "config", "--format", "json"],
                cwd=ROOT, env={**os.environ, "PULSE_AUTH_PASSWORD": "test",
                               "PULSE_INGEST_TOKEN": "test"}, text=True)
            services = json.loads(output)["services"]
            self.assertEqual(set(services), ROLES)
            for role, service in services.items():
                with self.subTest(path=path, role=role):
                    self.assertEqual(service.get("user"), "65532:65532")
                    self.assertTrue(service.get("read_only"))
                    self.assertFalse(service.get("privileged"))
                    self.assertFalse(service.get("cap_add"))
                    self.assertEqual(service.get("cap_drop"), ["ALL"])
                    self.assertIn("no-new-privileges:true", service["security_opt"])
                    self.assertNotIn("debug", service["image"])

    def test_helm(self):
        docs = render()
        account, = [d for d in docs if d["kind"] == "ServiceAccount"]
        self.assertIs(account.get("automountServiceAccountToken"), False)
        self.assertFalse({d["kind"] for d in docs} & {"Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding"})
        pods = {d["metadata"]["labels"]["app.kubernetes.io/component"]:
                d["spec"]["template"]["spec"] for d in docs if d["kind"] == "Deployment"}
        self.assertEqual(set(pods), ROLES)
        for role, pod in pods.items():
            with self.subTest(role=role):
                self.assertIs(pod["automountServiceAccountToken"], False)
                for field in ("hostPID", "hostIPC", "hostNetwork", "shareProcessNamespace", "initContainers"):
                    self.assertFalse(pod.get(field), field)
                self.assertFalse(any("hostPath" in volume for volume in pod["volumes"]))
                context = pod["securityContext"]
                self.assertIs(context["runAsNonRoot"], True)
                self.assertEqual(context["runAsUser"], 65532)
                self.assertEqual(context["runAsGroup"], 65532)
                self.assertEqual(context["seccompProfile"]["type"], "RuntimeDefault")
                container, = pod["containers"]
                self.assertEqual(container["name"], role)
                self.assertNotIn("debug", container["image"])
                self.assertEqual(container["imagePullPolicy"], "Always")
                security = container["securityContext"]
                self.assertIs(security.get("privileged"), False)
                self.assertIs(security["allowPrivilegeEscalation"], False)
                self.assertIs(security["readOnlyRootFilesystem"], True)
                self.assertEqual(security["capabilities"], {"drop": ["ALL"]})

    def test_image_digest_takes_precedence_over_tag(self):
        digests = {"viewer": "sha256:" + "a" * 64, "prober": "sha256:" + "b" * 64}
        docs = render("--set-string", "viewer.image.digest=" + digests["viewer"],
                      "--set-string", "prober.image.digest=" + digests["prober"])
        for doc in docs:
            if doc["kind"] == "Deployment":
                container, = doc["spec"]["template"]["spec"]["containers"]
                role = container["name"]
                self.assertEqual(container["image"], f"ghcr.io/nathapp-io/pulse/{role}@{digests[role]}")

    def test_operator_can_override_runtime_values(self):
        docs = render("--set", "podSecurityContext.runAsUser=10001",
                      "--set", "securityContext.readOnlyRootFilesystem=false")
        for doc in docs:
            if doc["kind"] == "Deployment":
                pod = doc["spec"]["template"]["spec"]
                self.assertEqual(pod["securityContext"]["runAsUser"], 10001)
                self.assertIs(pod["containers"][0]["securityContext"]["readOnlyRootFilesystem"], False)


if __name__ == "__main__":
    unittest.main()
