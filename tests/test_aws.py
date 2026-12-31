from unittest import TestCase
from unittest.mock import Mock, call

from route1io_connectors.aws import upload_to_s3


class TestUploadToS3(TestCase):
    def test_default_key(self):
        client = Mock()
        upload_to_s3(client, "reports", "out/a.csv")
        client.upload_file.assert_called_once_with(
            Filename="out/a.csv", Bucket="reports", Key="a.csv"
        )

    def test_options_are_forwarded_to_each_upload(self):
        client = Mock()
        options = {"ExtraArgs": {"ContentType": "text/csv"}, "Callback": Mock()}
        upload_to_s3(client, "reports", ["a.csv", "b.csv"], ["a", "b"], **options)
        self.assertEqual(client.upload_file.call_args_list, [
            call(Filename="a.csv", Bucket="reports", Key="a", **options),
            call(Filename="b.csv", Bucket="reports", Key="b", **options),
        ])
