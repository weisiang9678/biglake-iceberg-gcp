"""Unit tests for cdc_pipeline.pubsub_reader.core."""

from unittest.mock import MagicMock, patch

from cdc_pipeline.pubsub_reader.core import (
    create_pubsub_stream,
    create_pubsub_stream_via_client,
)
from pyspark.sql import DataFrame, SparkSession


class TestCreatePubsubStream:
    """Tests for create_pubsub_stream (native Spark connector path)."""

    def test_calls_readstream_with_pubsub_format(self) -> None:
        """create_pubsub_stream should configure readStream with 'pubsub' format."""
        mock_spark = MagicMock(spec=SparkSession)
        mock_reader = MagicMock()
        mock_spark.readStream = mock_reader
        mock_reader.format.return_value = mock_reader
        mock_reader.option.return_value = mock_reader

        create_pubsub_stream(
            spark=mock_spark,
            project_id="test-project",
            subscription_id="test-sub",
        )

        mock_reader.format.assert_called_once_with("pubsub")
        mock_reader.load.assert_called_once()

    def test_passes_project_and_subscription_options(self) -> None:
        """create_pubsub_stream should set pubsub.project and pubsub.subscription."""
        mock_spark = MagicMock(spec=SparkSession)
        mock_reader = MagicMock()
        mock_spark.readStream = mock_reader
        mock_reader.format.return_value = mock_reader
        mock_reader.option.return_value = mock_reader

        create_pubsub_stream(
            spark=mock_spark,
            project_id="my-project",
            subscription_id="my-sub",
        )

        option_calls = {
            call.args[0]: call.args[1] for call in mock_reader.option.call_args_list
        }
        assert option_calls["pubsub.project"] == "my-project"
        assert option_calls["pubsub.subscription"] == "my-sub"

    def test_returns_dataframe(self) -> None:
        """create_pubsub_stream should return whatever load() returns."""
        mock_spark = MagicMock(spec=SparkSession)
        mock_reader = MagicMock()
        mock_spark.readStream = mock_reader
        mock_reader.format.return_value = mock_reader
        mock_reader.option.return_value = mock_reader
        expected_df = MagicMock(spec=DataFrame)
        mock_reader.load.return_value = expected_df

        result = create_pubsub_stream(
            spark=mock_spark,
            project_id="p",
            subscription_id="s",
        )

        assert result is expected_df


class TestCreatePubsubStreamViaClient:
    """Tests for create_pubsub_stream_via_client (fallback path)."""

    @patch("google.cloud.pubsub_v1.SubscriberClient")
    def test_returns_empty_dataframe_when_no_messages(
        self,
        mock_subscriber_cls: MagicMock,
    ) -> None:
        """Should return empty DataFrame when no messages are available."""
        mock_client = MagicMock()
        mock_subscriber_cls.return_value = mock_client
        mock_response = MagicMock()
        mock_response.received_messages = []
        mock_client.pull.return_value = mock_response
        mock_client.subscription_path.return_value = (
            "projects/test/subscriptions/test-sub"
        )

        mock_spark = MagicMock(spec=SparkSession)
        empty_df = MagicMock(spec=DataFrame)
        mock_spark.createDataFrame.return_value = empty_df

        result = create_pubsub_stream_via_client(
            spark=mock_spark,
            project_id="test",
            subscription_id="test-sub",
        )

        assert result is empty_df
        mock_spark.createDataFrame.assert_called_once_with(
            [], "data: string, message_id: string"
        )

    @patch("google.cloud.pubsub_v1.SubscriberClient")
    def test_returns_dataframe_with_messages(
        self,
        mock_subscriber_cls: MagicMock,
    ) -> None:
        """Should create DataFrame from pulled messages."""
        mock_client = MagicMock()
        mock_subscriber_cls.return_value = mock_client
        mock_client.subscription_path.return_value = (
            "projects/test/subscriptions/test-sub"
        )

        mock_msg = MagicMock()
        mock_msg.message.data = b'{"payload":{"op":"c"}}'
        mock_msg.message.message_id = "msg-001"
        mock_msg.ack_id = "ack-001"

        mock_response = MagicMock()
        mock_response.received_messages = [mock_msg]
        mock_client.pull.return_value = mock_response

        mock_spark = MagicMock(spec=SparkSession)
        result_df = MagicMock(spec=DataFrame)
        mock_spark.createDataFrame.return_value = result_df

        result = create_pubsub_stream_via_client(
            spark=mock_spark,
            project_id="test",
            subscription_id="test-sub",
        )

        assert result is result_df
        mock_spark.createDataFrame.assert_called_once_with(
            [{"data": '{"payload":{"op":"c"}}', "message_id": "msg-001"}]
        )

    @patch("google.cloud.pubsub_v1.SubscriberClient")
    def test_acknowledges_messages(
        self,
        mock_subscriber_cls: MagicMock,
    ) -> None:
        """Should acknowledge all received messages after pulling."""
        mock_client = MagicMock()
        mock_subscriber_cls.return_value = mock_client
        mock_client.subscription_path.return_value = (
            "projects/test/subscriptions/test-sub"
        )

        mock_msg = MagicMock()
        mock_msg.message.data = b'{"test": true}'
        mock_msg.message.message_id = "msg-002"
        mock_msg.ack_id = "ack-002"

        mock_response = MagicMock()
        mock_response.received_messages = [mock_msg]
        mock_client.pull.return_value = mock_response

        mock_spark = MagicMock(spec=SparkSession)
        mock_spark.createDataFrame.return_value = MagicMock(spec=DataFrame)

        create_pubsub_stream_via_client(
            spark=mock_spark,
            project_id="test",
            subscription_id="test-sub",
        )

        mock_client.acknowledge.assert_called_once()
        ack_request = mock_client.acknowledge.call_args.kwargs["request"]
        assert "ack-002" in ack_request["ack_ids"]

    @patch("google.cloud.pubsub_v1.SubscriberClient")
    def test_does_not_ack_when_no_messages(
        self,
        mock_subscriber_cls: MagicMock,
    ) -> None:
        """Should not call acknowledge when there are no messages."""
        mock_client = MagicMock()
        mock_subscriber_cls.return_value = mock_client
        mock_response = MagicMock()
        mock_response.received_messages = []
        mock_client.pull.return_value = mock_response
        mock_client.subscription_path.return_value = (
            "projects/test/subscriptions/test-sub"
        )

        mock_spark = MagicMock(spec=SparkSession)
        mock_spark.createDataFrame.return_value = MagicMock(spec=DataFrame)

        create_pubsub_stream_via_client(
            spark=mock_spark,
            project_id="test",
            subscription_id="test-sub",
        )

        mock_client.acknowledge.assert_not_called()
