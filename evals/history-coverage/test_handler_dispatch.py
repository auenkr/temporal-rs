"""Unit checks for the Rust parsing helpers in handler_dispatch.py. Runs on Actions only."""
import unittest

import handler_dispatch as hd


class ParserTests(unittest.TestCase):
    def test_mask_hides_strings_and_comments_but_keeps_length(self):
        text = 'let a = "{ NOT_IMPLEMENTED }"; // } todo!\nlet b = \'{\';'
        masked = hd.mask(text)
        self.assertEqual(len(masked), len(text))
        self.assertNotIn('{ NOT', masked)
        self.assertNotIn('todo', masked)
        self.assertEqual(masked.count('{'), 0)
        self.assertIn('let b', masked)

    def test_match_brace_ignores_braces_in_strings(self):
        text = 'fn f() { let s = "}"; if x { y } }'
        masked = hd.mask(text)
        self.assertEqual(hd.match_brace(masked, masked.index('{')), len(text) - 1)

    def test_fn_extent_distinguishes_declaration_from_body(self):
        decl = hd.mask('fn g(x: u8) -> u8;')
        self.assertIsNone(hd.fn_extent(decl, decl.index('(')))
        body = hd.mask('fn g(x: u8) -> u8 { x }')
        open_idx, close_idx = hd.fn_extent(body, body.index('('))
        self.assertEqual(body[open_idx], '{')
        self.assertEqual(close_idx, len(body) - 1)

    def test_camel_to_snake(self):
        self.assertEqual(hd.camel_to_snake('GetDLQTasks'), 'get_dlq_tasks')
        self.assertEqual(hd.camel_to_snake('ReplicateEventsV2'), 'replicate_events_v2')


if __name__ == '__main__':
    unittest.main()
