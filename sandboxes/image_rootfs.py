from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class DockerImageConfig:
    entrypoint: tuple[str, ...] = ()
    command: tuple[str, ...] = ()
    env: tuple[str, ...] = ()
    working_dir: str = ""
    user: str = ""

    def __post_init__(self) -> None:
        for label, values in (
            ("entrypoint", self.entrypoint),
            ("command", self.command),
            ("env", self.env),
        ):
            if any(not isinstance(value, str) or "\0" in value for value in values):
                raise ValueError(f"Docker image {label} is invalid")
        if "\0" in self.working_dir or "\0" in self.user:
            raise ValueError("Docker image process configuration is invalid")

    @classmethod
    def from_inspection(cls, raw: object) -> DockerImageConfig:
        if not isinstance(raw, dict):
            raise ValueError("Docker image Config is invalid")

        def string_tuple(name: str) -> tuple[str, ...]:
            value = raw.get(name)
            if value is None:
                return ()
            if not isinstance(value, list) or not all(
                isinstance(item, str) for item in value
            ):
                raise ValueError(f"Docker image Config.{name} is invalid")
            return tuple(value)

        def optional_string(name: str) -> str:
            value = raw.get(name)
            if value is None:
                return ""
            if not isinstance(value, str):
                raise ValueError(f"Docker image Config.{name} is invalid")
            return value

        return cls(
            entrypoint=string_tuple("Entrypoint"),
            command=string_tuple("Cmd"),
            env=string_tuple("Env"),
            working_dir=optional_string("WorkingDir"),
            user=optional_string("User"),
        )
