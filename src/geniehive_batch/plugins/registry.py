from __future__ import annotations

from geniehive_batch.plugins.base import JobPlugin
from geniehive_batch.plugins.renunney import RenunneyTrack2Plugin


def builtin_plugins() -> dict[str, JobPlugin]:
    plugins: list[JobPlugin] = [RenunneyTrack2Plugin()]
    return {plugin.job_type: plugin for plugin in plugins}

