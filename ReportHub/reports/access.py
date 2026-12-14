from django.db.models import Exists, OuterRef

from control_plane.models import ControlPlaneProfileSourceAccess, ControlPlaneUser, Role
from reports.models import ReportProfileRecipient, ReportUserRecipient


def profile_source_grants(account):
    return ControlPlaneProfileSourceAccess.objects.filter(
        profile__memberships__user=account,
        profile__is_active=True,
        role__in=Role.values,
        created_at__isnull=False,
        profile__memberships__created_at__isnull=False,
    )


def report_access_start(report, account):
    if not account or not account.is_active or account.archived_at or not account.auth_user.is_active:
        return None

    source_starts = [
        max(grant, membership)
        for grant, membership in profile_source_grants(account).filter(
            source_id=report.source_id,
        ).values_list("created_at", "profile__memberships__created_at")
    ]
    if not source_starts:
        return None

    starts = list(ReportUserRecipient.objects.filter(
        report=report, user=account, created_at__isnull=False,
    ).values_list("created_at", flat=True))
    memberships = ReportProfileRecipient.objects.filter(
        report=report,
        profile__is_active=True,
        profile__memberships__user=account,
        created_at__isnull=False,
        profile__memberships__created_at__isnull=False,
    ).values_list("created_at", "profile__memberships__created_at")
    starts.extend(max(grant, membership) for grant, membership in memberships)
    return max(min(starts), min(source_starts)) if starts else None


def filter_authorized_executions(executions, account):
    if not account or not account.is_active or account.archived_at or not account.auth_user.is_active:
        return executions.none()

    source_grants = profile_source_grants(account).filter(
        source_id=OuterRef("report__source_id"),
        created_at__lte=OuterRef("created_at"),
        profile__memberships__user=account,
        profile__memberships__created_at__lte=OuterRef("created_at"),
    )
    user_grants = ReportUserRecipient.objects.filter(
        user=account, report_id=OuterRef("report_id"),
        created_at__lte=OuterRef("created_at"),
    )
    profile_grants = ReportProfileRecipient.objects.filter(
        report_id=OuterRef("report_id"),
        profile__is_active=True,
        profile__memberships__user=account,
        created_at__lte=OuterRef("created_at"),
        profile__memberships__created_at__lte=OuterRef("created_at"),
    )
    return executions.filter(
        Exists(source_grants),
        Exists(user_grants) | Exists(profile_grants),
    )


def report_recipient_accounts(report):
    user_ids = set(report.user_recipients.values_list("user_id", flat=True))
    user_ids.update(
        report.profile_recipients.values_list("profile__memberships__user_id", flat=True)
    )
    user_ids.discard(None)
    return ControlPlaneUser.objects.filter(pk__in=user_ids).select_related("auth_user")
