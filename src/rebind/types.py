from dataclasses import dataclass


@dataclass
class Pixel:
    r: int
    g: int
    b: int


@dataclass
class Point:
    x: int
    y: int


@dataclass
class Resolution:
    width: int
    height: int


@dataclass
class Modifiers:
    shift: bool
    ctrl: bool
    alt: bool
    win: bool


@dataclass
class WindowInfo:
    title: str
    process: str
    x: int
    y: int
    width: int
    height: int


@dataclass
class InputState:
    keys: list[str]
    modifiers: Modifiers
