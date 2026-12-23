from typing import Annotated

from cyclopts import Parameter
from pydantic import BaseModel, ByteSize, Field, ValidationInfo, field_validator


class Config(BaseModel, defer_build=True):
    token: Annotated[str, Parameter(alias="-t", env_var="BUNKR_TOKEN")]
    "API token for your account so that you can upload to a specific account/folder. You can also set the BUNKR_TOKEN environment variable for this"

    album: Annotated[str | None, Parameter(alias="-n")] = None
    "Name to use for album. If an album with this name already exists, add the files to that album"

    album_id: Annotated[int | None, Parameter(alias="-a")] = Field(default=None, gt=0)
    "Numeric ID of an existing album in your account. Use instead of --album."

    auto_album: Annotated[bool, Parameter(negative_bool=[])] = False
    "Create or reuse an album named after the input folder. Use instead of -n or -a."

    concurrent_uploads: Annotated[int, Parameter(alias="-c", show_default=False)] = Field(
        2, gt=0, le=50
    )
    "Set a fixed limit of 1 to 50 uploads. Omit to adapt between 1 and 3, starting at 2."

    chunk_size: ByteSize | None = Field(default=None, gt=0)
    "Size of chunks to use for uploads. 0 or `None` will use the server's maximum chunk size"

    public: bool = True
    "Enable the public link and public listing for new albums"

    retries: Annotated[int, Parameter(alias="-R")] = Field(default=3, gt=0)
    "Maximum upload attempts per file, including the first"

    chunk_retries: int = Field(default=2, gt=0)
    "Maximum attempts per chunk, including the first"

    delay: float = Field(default=1.0, ge=0)
    "How many seconds to wait in between failed upload attempts"

    @field_validator("album_id", mode="before")
    @classmethod
    def validate_album_id(cls, value: object, info: ValidationInfo) -> object:
        if value is None:
            return None
        if info.data.get("album") is not None:
            raise ValueError("Choose either --album (-n) or --album-id (-a).")
        digits = str(value)
        if not digits.isascii() or not digits.isdecimal():
            raise ValueError("Album ID must be a positive integer.")
        return value

    @field_validator("auto_album")
    @classmethod
    def validate_auto_album(cls, value: bool, info: ValidationInfo) -> bool:
        if value and (info.data.get("album") is not None or info.data.get("album_id") is not None):
            raise ValueError("Use --auto-album without --album (-n) or --album-id (-a).")
        return value
