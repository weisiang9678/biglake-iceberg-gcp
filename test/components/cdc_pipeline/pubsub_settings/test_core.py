"""Unit tests for cdc_pipeline.pubsub_settings.core."""

import os
from unittest.mock import patch

from cdc_pipeline.pubsub_settings.core import PubSubSettings


class TestPubSubSettings:
    """Tests for the PubSubSettings Pydantic model."""

    def test_defaults(self) -> None:
        """PubSubSettings should have sensible defaults."""
        settings = PubSubSettings(_env_file=None)
        assert settings.project_id == "local-project"
        assert settings.topic_id == "cdc-events"
        assert settings.subscription_id == "cdc-events-sub"
        assert settings.emulator_host is None

    def test_loads_from_environment(self) -> None:
        """PubSubSettings should load values from PUBSUB_ prefixed env vars."""
        env = {
            "PUBSUB_PROJECT_ID": "my-gcp-project",
            "PUBSUB_TOPIC_ID": "my-topic",
            "PUBSUB_SUBSCRIPTION_ID": "my-sub",
            "PUBSUB_EMULATOR_HOST": "localhost:8085",
        }
        with patch.dict(os.environ, env, clear=False):
            settings = PubSubSettings()

        assert settings.project_id == "my-gcp-project"
        assert settings.topic_id == "my-topic"
        assert settings.subscription_id == "my-sub"
        assert settings.emulator_host == "localhost:8085"

    def test_env_prefix(self) -> None:
        """The env prefix should be PUBSUB_."""
        assert PubSubSettings.model_config["env_prefix"] == "PUBSUB_"
