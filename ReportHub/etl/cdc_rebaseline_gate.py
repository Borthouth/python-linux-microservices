class CdcSourceRebaselineDeploymentFenceUnavailable(RuntimeError):
    pass


def require_deployment_fence():
    raise CdcSourceRebaselineDeploymentFenceUnavailable(
        "Source-wide CDC rebaseline is unavailable: deployment fencing and "
        "external-request and continuation recovery are not implemented."
    )
