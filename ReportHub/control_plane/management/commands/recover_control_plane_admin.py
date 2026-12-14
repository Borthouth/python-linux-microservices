from uuid import uuid4

from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from control_plane.models import (
    ControlPlanePermission,
    ControlPlaneProfile,
    ControlPlaneProfileMembership,
    ControlPlaneProfilePermission,
    ControlPlaneProfileSourceAccess,
    ControlPlaneUser,
    Role,
    SourceProfile,
)


class Command(BaseCommand):
    help = "Restore account/profile administration to an active Control Plane account."

    def add_arguments(self, parser):
        parser.add_argument("--username", required=True, help="Control Plane username.")
        parser.add_argument(
            "--full-access", action="store_true",
            help="Grant all active feature permissions and administrator access to current sources.",
        )

    @transaction.atomic
    def handle(self, *args, **options):
        account = ControlPlaneUser.objects.select_for_update().select_related("auth_user").filter(
            username=options["username"], is_active=True, archived_at__isnull=True,
            auth_user__is_active=True,
        ).first()
        if not account or hasattr(account.auth_user, "operations_account"):
            raise CommandError("An active, non-Operations Control Plane account is required.")
        codes = {"manage_accounts", "view_accounts", "view_profiles"}
        permissions = list(ControlPlanePermission.objects.filter(is_active=True))
        if not codes.issubset({permission.pk for permission in permissions}):
            raise CommandError("Account administration permissions are missing or inactive.")
        if not options["full_access"]:
            permissions = [permission for permission in permissions if permission.pk in codes]
        profile = ControlPlaneProfile.objects.create(
            name=f"Recovery {uuid4().hex}",
            description="Management-command recovery profile for account administration.",
        )
        for permission in permissions:
            ControlPlaneProfilePermission.objects.create(profile=profile, permission=permission)
        ControlPlaneProfileMembership.objects.create(profile=profile, user=account)
        if options["full_access"]:
            for source_id in SourceProfile.objects.values_list("pk", flat=True):
                ControlPlaneProfileSourceAccess.objects.create(
                    profile=profile, source_id=source_id, role=Role.ADMIN,
                )
        self.stdout.write(self.style.SUCCESS(
            f'{"Full access" if options["full_access"] else "Account administration"} restored for "{account.username}".'
        ))
