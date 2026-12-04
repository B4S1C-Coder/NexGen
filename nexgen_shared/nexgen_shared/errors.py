class NexGenError(Exception):

    code: str

    def __init__(self, message: str = "") -> None:
        super().__init__(message)
        self.message = message

    def __str__(self) -> str:
        if self.message:
            return f"[{self.code}] {self.message}"
        return f"[{self.code}]"


class E001SchemaLinkingFailure(NexGenError):

    code = "E001"


class E002KqlSyntaxError(NexGenError):

    code = "E002"


class E003ElasticsearchTimeout(NexGenError):

    code = "E003"


class E004VectorStoreUnreachable(NexGenError):

    code = "E004"


class E005LlmInferenceTimeout(NexGenError):

    code = "E005"


class E006ContextWindowExceeded(NexGenError):

    code = "E006"


class E007KnowledgeConflictUnresolved(NexGenError):

    code = "E007"


class E008TopologyVerificationRejected(NexGenError):

    code = "E008"
