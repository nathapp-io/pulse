"""Offline checks for optional viewer alerting."""
import unittest

import yaml

from credentials import render


class Alerting(unittest.TestCase):
    def values(self):
        return {"viewer": {"alerting": {"existingConfigMap": "alerts",
                                       "tokenSecrets": {"OPS_BOT": {"name": "bots", "key": "telegram"}}},
                           "ingest": {"existingTokensSecret": "ingest"}}}

    def manifests(self, values):
        result = render(values)
        self.assertEqual(result.returncode, 0, result.stderr)
        return [d for d in yaml.safe_load_all(result.stdout) if d]

    def test_enabled(self):
        values = self.values()
        values["prober"] = {"enabled": False}
        docs = self.manifests(values)
        spec = next(d["spec"]["template"]["spec"] for d in docs if d["kind"] == "Deployment")
        container = spec["containers"][0]
        env = {item["name"]: item for item in container["env"]}
        self.assertEqual(env["OPS_BOT"]["valueFrom"]["secretKeyRef"], {"name": "bots", "key": "telegram"})
        self.assertEqual(env["PULSE_ALERT_CONFIG"]["value"], "/etc/pulse-alerts/alerts.yaml")
        mounts = {m["mountPath"] for m in container["volumeMounts"]}
        self.assertTrue({"/etc/pulse", "/etc/pulse-alerts"} <= mounts)
        policy = next(d["spec"] for d in docs if d["kind"] == "NetworkPolicy")
        self.assertIn({"ports": [{"protocol": "TCP", "port": 443}]}, policy["egress"])

    def test_off_and_prober_only(self):
        for values in ({}, {"viewer": dict(self.values()["viewer"], enabled=False),
                            "prober": {"viewerUrl": "https://viewer", "enabled": True},
                            }):
            if "prober" in values:
                values["viewer"]["ingest"] = {"existingSecret": "edge"}
            docs = self.manifests(values)
            for d in docs:
                if d["kind"] == "Deployment":
                    self.assertNotIn("PULSE_ALERT_CONFIG", str(d))
                if d["kind"] == "NetworkPolicy" and d["metadata"]["name"].endswith("-viewer"):
                    self.assertEqual({p["port"] for r in d["spec"]["egress"] for p in r["ports"]}, {53})

    def test_durability_guards(self):
        for change in ({"persistence": {"enabled": False}}, {"replicaCount": 2},
                       {"persistence": {"enabled": False}, "store": "memory"}):
            values = self.values()
            values["viewer"].update(change)
            self.assertNotEqual(render(values).returncode, 0)


if __name__ == "__main__":
    unittest.main()
