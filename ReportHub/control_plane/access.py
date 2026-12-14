from django.contrib.auth.decorators import user_passes_test
from django.core.exceptions import PermissionDenied
from functools import wraps
from inspect import signature

from control_plane.models import (
    AnnouncementPermission,
    ControlPlaneProfilePermission,
    ControlPlaneProfileSourceAccess,
    ControlPlaneUser,
    Role,
)


_ROLE_RANK = {
    Role.VIEWER: 0,
    Role.ANALYST: 1,
    Role.ADMIN: 2,
}


def effective_source_roles(user):
    if not getattr(user, "is_authenticated", False) or not user.is_active:
        return {}

    account = ControlPlaneUser.objects.filter(auth_user_id=user.pk).first()
    if (
        not account or not account.is_active or account.archived_at
        or hasattr(user, "operations_account")
    ):
        return {}

    roles = {}
    profile_access = ControlPlaneProfileSourceAccess.objects.filter(
        profile__memberships__user=account,
        profile__is_active=True,
    ).values_list("source_id", "role")
    for source_id, role in profile_access:
        current_role = roles.get(source_id)
        if role in _ROLE_RANK and (
            current_role is None or _ROLE_RANK[role] > _ROLE_RANK[current_role]
        ):
            roles[source_id] = role

    return roles


def authorized_source_ids(user, role=None):
    source_roles = effective_source_roles(user)
    if role is None:
        return list(source_roles)
    return [
        source_id
        for source_id, effective_role in source_roles.items()
        if _ROLE_RANK[effective_role] >= _ROLE_RANK[role]
    ]


def has_source_access(user):
    return bool(effective_source_roles(user))


def effective_profile_permissions(user):
    if not getattr(user, "is_authenticated", False) or not user.is_active:
        return set()

    if hasattr(user, "operations_account"):
        return set()

    return set(
        ControlPlaneProfilePermission.objects.filter(
            profile__memberships__user__auth_user_id=user.pk,
            profile__memberships__user__is_active=True,
            profile__memberships__user__archived_at__isnull=True,
            profile__is_active=True,
            permission__is_active=True,
        ).values_list("permission_id", flat=True)
    )


def has_profile_permission(user, permission):
    return permission in effective_profile_permissions(user)


def profile_permission_required(permission):
    def check(user):
        if not user.is_authenticated:
            return False
        if not has_profile_permission(user, permission):
            raise PermissionDenied
        return True

    return user_passes_test(check, login_url="control_plane:login")


def profile_permission_by_method(view_permission, action_permission):
    def decorate(view):
        read_view = profile_permission_required(view_permission)(view)
        action_view = profile_permission_required(action_permission)(view)

        @wraps(view)
        def guarded(request, *args, **kwargs):
            target = read_view if request.method in ("GET", "HEAD") else action_view
            return target(request, *args, **kwargs)
        return guarded
    return decorate


def source_role_required(role=None, kwarg="pk"):
    def decorate(view):
        view_signature = signature(view)
        @wraps(view)
        def guarded(request, *args, **kwargs):
            source_id = view_signature.bind(request, *args, **kwargs).arguments[kwarg]
            if source_id not in authorized_source_ids(request.user, role=role):
                raise PermissionDenied
            return view(request, *args, **kwargs)
        return guarded
    return decorate


def effective_announcement_permissions(user):
    return effective_profile_permissions(user).intersection(AnnouncementPermission.values)


def has_announcement_permission(user, permission):
    permissions = effective_announcement_permissions(user)
    if permission == AnnouncementPermission.PUBLISH_CROSS_PLANE:
        return (
            AnnouncementPermission.PUBLISH in permissions
            and permission in permissions
        )
    return permission in permissions
