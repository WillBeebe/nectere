import os
import unittest
from bridge import LiveBrain
from brain import sentences

@unittest.skipUnless(os.environ.get("TALK_MIND"), "Use ./run.sh check to build the Fari peer")
class SpokenForms(unittest.TestCase):
    def setUp(self):
        self.b = LiveBrain("rules")
        self.addCleanup(self.b.close)

    def ask(self, text):
        return " ".join(self.b.reply(text)).lower()

    def test_quantity_and_chain(self):
        self.ask("There are four notebooks in the green box.")
        self.ask("The green box is on the desk.")
        self.assertIn("four notebooks are in the green box, on the desk", self.ask("Where are the notebooks?"))
        self.assertIn("desk", self.ask("How do you know?"))
        self.ask("Clear memory")
        self.assertNotIn("desk", self.ask("Where are the notebooks?"))

    def test_day_correction(self):
        self.ask("My meeting is on Monday")
        self.ask("Sorry, I meant Wednesday, not Monday.")
        self.assertIn("wednesday", self.ask("What day is my meeting?"))
        for i in range(6): self.ask("Thanks")
        self.assertIn("wednesday", self.ask("When is my meeting?"))
        self.ask("Forget my meeting")
        self.assertNotIn("wednesday", self.ask("When is my meeting?"))

    def test_failed_or_unanchored_correction(self):
        self.ask("My lesson is on Friday.")
        self.ask("I meant Tuesday, not Saturday")
        self.ask("I meant Wednesday")
        self.assertIn("friday", self.ask("When is my lesson?"))

    def test_comparison(self):
        self.ask("I prefer pears over bananas")
        self.assertIn("pears", self.ask("What do I like?"))
        self.ask("I prefer grapes to figs")
        self.assertIn("grapes", self.ask("What do I like?"))
        self.ask("I prefer plums to apples?")
        self.assertIn("grapes", self.ask("What do I like?"))

    def test_isolation(self):
        peer = LiveBrain("rules")
        self.addCleanup(peer.close)
        self.ask("My name is Vera.")
        self.assertNotIn("Vera", " ".join(peer.reply("What is my name?")))

class DecoderTest(unittest.TestCase):
    def test_stream(self):
        self.assertEqual(list(sentences(["You ", "asked", ".", " Hi!", " Bye."])), ["You asked.", "Hi!"])
