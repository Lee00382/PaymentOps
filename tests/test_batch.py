from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock
from contextlib import closing

from paymentops.batch import run_batch
from paymentops.ledger import Ledger
from paymentops.sample import sample


class Batch(TestCase):
    def test_optional_s3(self):
        with TemporaryDirectory() as tmp:
            url = str(Path(tmp) / "test.sqlite")
            with closing(Ledger(url)) as db:
                for event in sample():
                    db.ingest(event)
            s3 = mock.Mock()
            self.assertEqual(run_batch("day", url, tmp, client=s3), dict(payment_ids=48, review=9))
            s3.put_object.assert_not_called()
            run_batch("day", url, tmp, bucket="example", client=s3)
            self.assertEqual(s3.put_object.call_count, 3)
            for call in s3.put_object.call_args_list:
                self.assertEqual(call.kwargs["ServerSideEncryption"], "AES256")
                self.assertTrue(call.kwargs["Key"].startswith("paymentops/day/"))
                self.assertTrue(call.kwargs["Body"])

    def test_invalid_directory(self):
        with self.assertRaises(ValueError):
            run_batch("../unsafe", "", ".")
