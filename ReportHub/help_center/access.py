from control_plane.access import authorized_source_ids, effective_profile_permissions
from control_plane.models import Role
from help_center.guides import available_guides


def control_guides(user):
    return available_guides(
        "control",
        effective_profile_permissions(user),
        source_admin=bool(authorized_source_ids(user, Role.ADMIN)),
    )


def operations_guides(account):
    permissions = {
        permission.code for permission in account.profile.permissions.all()
    } if account.profile_id else set()
    return available_guides("operations", permissions)
