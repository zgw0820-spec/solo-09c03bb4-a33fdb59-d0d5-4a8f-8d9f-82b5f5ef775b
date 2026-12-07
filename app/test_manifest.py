"""Unit tests for the manifest / Early-Hints prefetch pure logic.

Run with:  python3 -m unittest app.test_manifest -v
"""

from __future__ import annotations

import unittest

from app import manifest


class CatalogTest(unittest.TestCase):
    def test_catalog_specs_have_real_consistent_digests(self):
        catalog = manifest.build_catalog(alpha_size=4096, beta_size=8192)
        self.assertEqual(set(catalog), {"alpha", "beta"})
        for key, spec in catalog.items():
            self.assertEqual(spec.size, {"alpha": 4096, "beta": 8192}[key])
            self.assertEqual(len(spec.sha256), 64)
            # The advertised digest must equal the hash of the served bytes.
            chunks = b"".join(
                spec.chunk(o, min(4096 if key == "alpha" else 8192, 65536 - o))
                for o in range(0, spec.size, 65536)
            )
            self.assertEqual(manifest.sha256_hex(chunks), spec.sha256)
            self.assertTrue(spec.url.startswith("/artifact?candidate="))

    def test_ring_chunk_matches_direct_rotation(self):
        for shift in (0, 11, 47, 255):
            n = 5000
            got = manifest.ring_chunk(1234, n, shift)
            want = bytes((1234 + i + shift) & 0xFF for i in range(n))
            self.assertEqual(got, want)

    def test_zero_shift_checksum_matches_legacy_ring(self):
        n = 600_000
        # Full 0..255 cycles sum to 32640 each; remainder formula.
        full, rem = divmod(n, 256)
        self.assertEqual(
            manifest.ring_checksum(n), full * 32640 + rem * (rem - 1) // 2
        )

    def test_plans_reference_two_same_origin_artifact_urls(self):
        plans = manifest.build_plans(
            manifest.build_catalog(1024, 2048),
            delay_hit=0.1,
            delay_switch=0.1,
            delay_staged_full=0.1,
            delay_fail=0.1,
        )
        self.assertEqual(set(plans), {"hit", "switch", "staged-full", "fail"})
        for mode, plan in plans.items():
            urls = [c.url for c in plan.candidates]
            self.assertEqual(len(urls), 2)
            self.assertTrue(all(u.startswith("/artifact?candidate=") for u in urls))
            self.assertIn(plan.selected_key, {c.key for c in plan.candidates})
        self.assertFalse(plans["hit"].fail)
        self.assertTrue(plans["fail"].fail)
        # Final body is JSON with selected url + sha256.
        body = plans["hit"].final_body()
        import json

        payload = json.loads(body)
        self.assertEqual(payload["selected"]["key"], "alpha")
        self.assertTrue(payload["selected"]["url"].startswith("/artifact"))
        self.assertEqual(len(payload["selected"]["sha256"]), 64)
        fail_body = json.loads(plans["fail"].failure_body())
        self.assertEqual(fail_body["status"], "failed")

    def test_candidate_by_url_matches(self):
        plan = manifest.build_plans()["switch"]
        self.assertIsNotNone(plan.candidate_by_url("/artifact?candidate=beta"))
        self.assertEqual(
            plan.candidate_by_url("/artifact?candidate=beta").key, "beta"
        )
        self.assertIsNone(plan.candidate_by_url("/artifact?candidate=nope"))


class LinkParsingTest(unittest.TestCase):
    def test_parse_two_separate_link_header_fields(self):
        headers = [
            (":status", "103"),
            ("link", '</artifact?candidate=alpha>; rel=preload; as=fetch; data-candidate="alpha"'),
            ("link", '</artifact?candidate=beta>; rel=preload; as=fetch; data-candidate="beta"'),
        ]
        hints = manifest.parse_link_headers(headers)
        self.assertEqual([h.uri for h in hints], [
            "/artifact?candidate=alpha",
            "/artifact?candidate=beta",
        ])
        self.assertEqual(hints[0].rel, "preload")
        self.assertEqual(hints[0].as_type, "fetch")
        self.assertEqual(hints[0].candidate, "alpha")
        self.assertEqual(hints[1].params["data-candidate"], "beta")

    def test_parse_comma_separated_links_in_one_field(self):
        value = (
            '</artifact?candidate=alpha>; rel=preload; as=fetch, '
            '</artifact?candidate=beta>; rel=preload; as=fetch'
        )
        hints = manifest.parse_link_value(value)
        self.assertEqual(len(hints), 2)
        self.assertEqual(hints[1].candidate, "beta")

    def test_bytes_header_names_and_values(self):
        headers = [
            (b"Link", b'</artifact?candidate=alpha>; rel=preload')
        ]
        hints = manifest.parse_link_headers(headers)
        self.assertEqual(len(hints), 1)
        self.assertEqual(hints[0].uri, "/artifact?candidate=alpha")

    def test_ignores_non_link_headers(self):
        self.assertEqual(manifest.parse_link_headers([("content-type", "text")]), [])


class StagingStoreTest(unittest.TestCase):
    def test_hard_cap_never_exceeded(self):
        store = manifest.StagingStore(max_bytes=100)
        self.assertTrue(store.admit("alpha", 60))
        self.assertTrue(store.admit("beta", 40))
        self.assertEqual(store.used, 100)
        # One more byte for either key is rejected.
        self.assertFalse(store.admit("alpha", 1))
        self.assertFalse(store.admit("beta", 1))
        self.assertEqual(store.used, 100)
        self.assertEqual(store.peak_used, 100)

    def test_admit_chunk_splits_at_cap_and_preserves_order(self):
        store = manifest.StagingStore(max_bytes=10)
        head, rest = manifest.admit_chunk(store, "alpha", b"0123456789ABCDEFGHIJ")
        self.assertEqual(head, b"0123456789")  # exactly fills the cap
        self.assertEqual(rest, b"ABCDEFGHIJ")
        self.assertEqual(store.used, 10)
        # No room left: a new chunk parks entirely.
        head2, rest2 = manifest.admit_chunk(store, "beta", b"xx")
        self.assertEqual(head2, b"")
        self.assertEqual(rest2, b"xx")

    def test_discard_releases_capacity(self):
        store = manifest.StagingStore(100)
        store.admit("alpha", 60)
        store.admit("beta", 40)
        released = store.discard("alpha")
        self.assertEqual(released, 60)
        self.assertEqual(store.used, 40)
        self.assertTrue(store.admit("alpha", 60))  # room again
        self.assertEqual(store.used, 100)

    def test_commit_lifts_cap_for_selected_key(self):
        store = manifest.StagingStore(100)
        store.admit("alpha", 100)
        store.commit("alpha")
        # Its bytes leave cap accounting; the committed artifact may grow.
        self.assertEqual(store.used, 0)
        self.assertTrue(store.admit("alpha", 9000))
        self.assertEqual(store.per_key["alpha"], 9100)
        self.assertEqual(store.staged_total, 9100)
        # Uncommitted keys still share the original cap: 100 B fit, the next
        # byte does not. (The orchestrator discards unselected keys right after
        # selection, so in practice no second key remains.)
        self.assertTrue(store.admit("beta", 100))
        self.assertEqual(store.used, 100)
        self.assertFalse(store.admit("beta", 1))

    def test_discard_all_clears_everything(self):
        store = manifest.StagingStore(100)
        store.admit("alpha", 30)
        store.commit("beta")
        store.admit("beta", 500)
        released = store.discard_all()
        self.assertEqual(released, 530)
        self.assertEqual(store.used, 0)
        self.assertEqual(store.staged_total, 0)
        self.assertEqual(store.per_key, {})
        self.assertEqual(store.committed, set())

    def test_invalid_cap_rejected(self):
        with self.assertRaises(ValueError):
            manifest.StagingStore(0)
        with self.assertRaises(ValueError):
            manifest.StagingStore(-1)


class DigestTest(unittest.TestCase):
    def test_verify_sha256(self):
        data = b"toolchain artifact body" * 100
        digest = manifest.sha256_hex(data)
        self.assertTrue(manifest.verify_sha256(data, digest))
        self.assertTrue(manifest.verify_sha256(data, digest.upper()))
        self.assertFalse(manifest.verify_sha256(data, "0" * 64))
        self.assertFalse(manifest.verify_sha256(data, ""))


if __name__ == "__main__":
    unittest.main()
