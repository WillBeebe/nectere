"""Black-box dialogue tests over real signed peers, plus HTTP and audio checks."""
import base64
from http.client import HTTPConnection
import json
from threading import Thread
import unittest

from dialogue import ROOT, Dialogue, input_pcm, samples
from english import English
from fit import fit
from server import Lab
from speech import Speech


class Conversations(unittest.TestCase):
    def setUp(self):
        self.d = Dialogue()
        self.addCleanup(self.d.close)
        self.last = None

    def turn(self, text, response, phrase=None):
        row = self.d.talk(text)
        self.assertTrue(row['verified'])
        self.assertNotEqual(self.last, row['root'])
        self.last = row['root']
        self.assertEqual(row['answer'][0], response, row)
        if phrase:
            self.assertIn(phrase.lower(), row['reply'].lower())
        return row

    def test_correction_changes_identical_request(self):
        self.turn('My keys are in the blue bag.',101)
        self.turn('The blue bag is in the kitchen.',101)
        old = self.turn('Where are my keys?',102,'kitchen')
        self.turn('Actually I moved the blue bag to the office.',101,'office')
        self.turn('Why?',112)
        new = self.turn('Where are my keys?',102,'office')
        self.assertNotEqual(old['answer'],new['answer'])
        self.assertEqual(old['tokens'],new['tokens'])
        self.assertNotIn('kitchen',self.turn('How do you know?',103,'office')['reply'])
        self.turn('Is my bag in my office?',109)
        self.turn('Are my keys in the kitchen?',110)
        self.turn('What is in the office?',107,'keys')
        self.turn('The office is in my bag.',111)
        self.turn('Where did I leave my keys?',102,'office')
        self.turn('Forget about the blue bag.',105)
        self.assertNotIn('office',self.turn('Where are my keys?',102,'blue bag')['reply'])

    def test_ask_then_follow_up(self):
        self.turn('Where are my glasses?',104)
        self.turn('In the red box.',101,'glasses')
        self.turn('Where are they?',102,'red box')
        self.turn('I moved them to my backpack.',101)
        self.turn('Where did I put them?',102,'backpack')
        self.turn('Forget my glasses',105)
        self.turn('Where are they?',104)

    def test_ambiguity_and_non_reuse(self):
        self.turn('My red coat is in the hall.',101)
        self.turn('My blue coat is in the closet.',101)
        self.turn('Where is my coat?',118,'blue coat')
        row = self.turn('The red one.',102,'hall')
        self.assertEqual(row['tokens'][0],15)
        self.turn('The red one.',114)
        self.turn('My phone is in the coat.',118)
        self.turn('The blue coat.',101,'blue coat')
        self.turn('Where is my phone?',102,'closet')
        self.turn('I put my coat on the sofa.',118)
        self.turn('The red one',126)
        self.turn('Where is the coat?',118)
        self.turn('What is my name?',121)
        self.turn('The blue one',114)

    def test_positions_and_corrections(self):
        self.turn('My glasses are under the book.',126,'under')
        self.turn('The book is on the desk.',126,'on')
        self.turn('The desk is in the studio.',101)
        self.turn('Where are my glasses?',127,'studio')
        self.turn('Why?',128,'book is on the desk')
        self.turn('Are my glasses under the book?',129)
        self.turn('Are my glasses in the studio?',129)
        self.turn('Are my glasses on the desk?',130)
        self.turn('What is on the desk?',131,'book')
        self.turn('They are beside the book.',111)
        self.turn('My glasses are beside the book.',126)
        self.turn('Where are they?',127,'beside the book')
        self.turn('Where is the desk?',102,'studio')

    def test_attributes(self):
        self.turn('My name is Sam.',119,'Sam')
        self.turn('Who am I?',120,'Sam')
        self.turn('I like jazz.',119,'jazz')
        self.turn('What do I like?',120,'jazz')
        self.turn('My favorite color is green.',119,'green')
        self.turn('Actually my favorite color is blue.',119,'blue')
        self.turn('What is my favourite colour?',120,'blue')
        self.turn('My watch is on my desk.',126)
        self.turn('What do you remember?',132,'blue')
        self.assertNotIn('desk',self.turn('What do you remember about me?',123,'jazz')['reply'])
        self.turn('Forget my favorite color',122)
        self.turn('What is my favorite color?',121)
        self.turn('The launch is Friday.',119)
        self.turn('When is the launch?',120,'friday')

    def test_separate_sessions_and_clear(self):
        self.turn('My name is Sam.',119)
        first = self.turn('My ring is in my pocket.',101)
        with Dialogue() as other:
            self.assertEqual(other.talk('Where is my ring?')['answer'][0],104)
            self.assertEqual(other.talk('What is my name?')['answer'][0],121)
        self.turn('Forget everything',106)
        self.turn('Where is it?',104)
        self.assertNotEqual(self.turn('Where is my ring?',104)['tokens'][1], first['tokens'][1])
        self.turn('What is my name?',121)

    def test_defer_rather_than_invent(self):
        self.turn('Hello',113)
        self.turn('What can you do?',115)
        self.turn('Thank you',116)
        self.turn('Repeat that',116)
        self.turn('My keys are in my backpack.',101)
        for line in ('My keys are not in my car', 'Maybe the keys are in my office',
                     'I put them in my car or my desk', 'Open the garage door', 'Will it rain?',
                     'My keys are in my car?', 'If my car is in my garage', 'Where are my keys and my wallet?'):
            self.turn(line,114)
        self.turn('Where are my keys?',102,'backpack')

    def test_weights(self):
        self.assertEqual(fit(),json.loads((ROOT/'pointer.json').read_text()))


class LocalSpeech(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.speech = Speech()

    def test_no_voice(self):
        self.assertEqual(self.speech.listen(bytes(32000)),'')

    def test_soundalikes_require_a_choice(self):
        with Dialogue() as chat:
            chat.talk('My phone is on the desk')
            before = chat.talk('The desk is in the bedroom')
            row = chat.talk('is my foam in the bedroom',self.speech.pronunciation)
            self.assertEqual(row['answer'][0],118)
            self.assertEqual(row['facts'],before['facts'])
            self.assertEqual(chat.talk('the first one')['answer'][0],129)
            self.assertEqual(chat.talk('where is my foam')['answer'][0],104)
            chat.talk('My mug is in the kitchen')
            self.assertEqual(chat.talk('where is my rug',self.speech.pronunciation)['answer'][0],118)
            self.assertEqual(chat.talk('my rug')['answer'][0],104)

    def test_voice_and_api(self):
        with Lab(0,self.speech) as lab:
            thread = Thread(target=lab.serve_forever,daemon=True)
            thread.start()
            def send(payload, path='/turn', origin=None):
                conn = HTTPConnection(*lab.server_address,timeout=30)
                headers = {'Content-Type':'application/json'}
                if origin:
                    headers['Origin'] = origin
                try:
                    conn.request('POST',path,json.dumps(payload),headers)
                    response = conn.getresponse()
                    self.assertEqual(response.getheader('Cache-Control'),'no-store')
                    return response.status,json.loads(response.read())
                finally:
                    conn.close()
            try:
                self.assertEqual(send({'example':0},origin='https://example.org')[0],403)
                self.assertEqual(send({'example':False})[0],400)
                self.assertEqual(send({'pcm':base64.b64encode(bytes(32000)).decode()})[0],400)
                self.assertEqual(send({'session':'invalid','example':0})[0],410)
                session=''
                for i, op in enumerate([101,101,102,101,102,103]):
                    req = dict(session=session,example=i)
                    if i==4:
                        clip = input_pcm((ROOT/'demo/prompt-2.wav').read_bytes())
                        req = dict(session=session,pcm=base64.b64encode(clip).decode())
                    status,row = send(req)
                    self.assertEqual(status,200,row.get('error'))
                    self.assertEqual(row['answer'][0],op)
                    self.assertEqual(row['turn'],i+1)
                    self.assertTrue(row['verified'])
                    self.assertTrue(not session or row['session']==session)
                    session=row['session']
                    rate, pcm = samples(base64.b64decode(row['voice']))
                    self.assertEqual(rate,24000)
                    self.assertTrue(pcm.any())
                self.assertIn('office',row['reply'])
                self.assertEqual(send({'session':session},'/reset')[0],200)
                self.assertEqual(send({'session':session,'text':'Where are my keys?'})[0],410)
            finally:
                lab.shutdown()
                thread.join()


if __name__ == '__main__':
    unittest.main()
