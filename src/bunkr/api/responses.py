# ruff: noqa: N815
import dataclasses
from datetime import datetime, timedelta
from typing import Annotated

import yarl
from pydantic import (
    BaseModel,
    ByteSize,
    Field,
    HttpUrl,
    PlainSerializer,
    PlainValidator,
    field_validator,
)

HttpURL = Annotated[
    yarl.URL,
    PlainValidator(lambda url: yarl.URL(str(HttpUrl(url)))),
    PlainSerializer(str, return_type=str, when_used="json"),
]


@dataclasses.dataclass(slots=True)
class ChunkSize:
    max: ByteSize
    default: ByteSize
    timeout: timedelta


@dataclasses.dataclass(slots=True)
class FileIDLimits:
    min: int
    max: int
    default: int
    force: bool


@dataclasses.dataclass(slots=True)
class StripTags:
    blacklistExtensions: set[str]
    default: bool
    force: bool
    video: bool


@dataclasses.dataclass(slots=True)
class Permissions:
    admin: bool
    moderator: bool
    superadmin: bool
    user: bool
    vip: bool
    vvip: bool


@dataclasses.dataclass(slots=True)
class Album:
    descriptionHtml: str
    download: bool
    editedAt: datetime
    enabled: bool
    id: int
    identifier: str
    name: str
    public: bool
    size: ByteSize
    timestamp: datetime
    uploads: int
    zipGeneratedAt: datetime
    zipSize: ByteSize | None


class _Response(BaseModel, populate_by_name=True, defer_build=True):
    description: str = ""
    success: bool = True


class FileResponse(_Response):
    name: str
    url: HttpURL | None
    recovered_id: int | None = Field(default=None, exclude=True)

    def model_post_init(self, *_) -> None:
        if self.url is None and self.recovered_id is None:
            self.success = False


class UploadResponse(_Response):
    files: list[FileResponse] = []


class ListedUpload(BaseModel):
    id: int
    albumid: int | None
    size: int
    slug: str | None = None
    name: str | None = None
    original: str | None = None
    finalurl: str | None = None
    basedomain: str | None = None

    @field_validator("finalurl", "basedomain", mode="before")
    @classmethod
    def _optional_link(cls, value: object) -> str | None:
        # Link metadata is optional and must not invalidate an entire listing.
        return value if isinstance(value, str) else None

    def recovered_response(self, filename: str) -> UploadResponse:
        # Some listings expose only an ID. Never invent a file link in that case.
        url = None
        try:
            if self.finalurl:
                link = yarl.URL(self.finalurl)
                if (
                    link.scheme == "https"
                    and link.host
                    and link.path.startswith("/f/")
                    and link.name
                    and (not self.slug or link.name == self.slug)
                ):
                    url = str(link)
            if not url and self.basedomain and self.slug:
                host = self.basedomain.removeprefix("https://").rstrip("/")
                url = str(yarl.URL.build(scheme="https", host=host, path=f"/f/{self.slug}"))
            file = FileResponse(name=filename, url=url, recovered_id=self.id)
        except ValueError:
            file = FileResponse(name=filename, url=None, recovered_id=self.id)
        return UploadResponse(description="Confirmed by destination listing", files=[file])


class CreateAlbumResponse(_Response):
    id: int


class VerifyTokenResponse(_Response):
    defaultRetentionPeriod: timedelta
    group: str
    permissions: Permissions
    retentionPeriods: list[timedelta]
    username: str


class InfoResponse(_Response):
    chunkSize: ChunkSize
    defaultTemporaryUploadAge: int
    enableUserAccounts: bool
    fileIdentifierLength: FileIDLimits
    maintenance: bool
    maxSize: ByteSize
    private: bool
    stripTags: StripTags
    temporaryUploadAges: list[int]


class NodeResponse(_Response):
    url: HttpURL
