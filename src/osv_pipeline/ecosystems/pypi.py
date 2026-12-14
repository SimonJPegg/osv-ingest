from osv_pipeline.process import ProcessorSpec


def pypi_spec() -> ProcessorSpec:
    """PyPI's processor. Bump the version whenever its output would change."""
    return ProcessorSpec(ecosystem="PyPI", version=1)
