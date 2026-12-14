from django.contrib import messages
from django.contrib.auth import update_session_auth_hash
from django.contrib.auth.decorators import login_required
from django.contrib.auth.forms import PasswordChangeForm
from django.contrib.auth.password_validation import password_validators_help_texts
from django.contrib.auth.views import LoginView
from django.core.exceptions import ValidationError
from django.core.paginator import Paginator
from django.db import IntegrityError, transaction
from django.db.models import Q
from django.http import Http404
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.utils import timezone
from django.views.decorators.http import require_GET, require_POST

from control_plane.access import (
    effective_announcement_permissions, has_profile_permission, profile_permission_by_method, profile_permission_required,
)
from control_plane.forms.accounts import (
    ControlPlaneProfileForm,
    ControlPlaneProfileSourceAccessForm,
    ControlPlaneSelfProfileForm,
    ControlPlaneUserForm,
)
from control_plane.models import (
    ControlPlanePermission,
    ControlPlaneProfile,
    ControlPlaneProfileSourceAccess,
    ControlPlaneUser,
)
from control_plane.utils import add_email_conflict_error, user_identity, validate_control_plane_email


class ControlPlaneLoginView(LoginView):
    def get_default_redirect_url(self):
        if not has_profile_permission(self.request.user, "view_dashboard"):
            return reverse("control_plane:user_profile")
        return super().get_default_redirect_url()


@login_required
@profile_permission_by_method("view_accounts", "manage_accounts")
def account_list_view(request):
    if request.method == "POST":
        form = ControlPlaneUserForm(request.POST)
        if form.is_valid():
            try:
                account = form.save(request.user)
            except IntegrityError:
                if not add_email_conflict_error(form):
                    raise
            else:
                messages.success(request, f"Created Control Plane account {user_identity(account.auth_user)['label']}.")
                return redirect("control_plane:account_list")
    else:
        form = ControlPlaneUserForm()

    accounts = ControlPlaneUser.objects.filter(archived_at__isnull=True).select_related("auth_user").prefetch_related(
        "profiles"
    )
    query = request.GET.get("q", "").strip()
    status = request.GET.get("status", "")
    if query:
        accounts = accounts.filter(
            Q(username__icontains=query)
            | Q(email__icontains=query)
            | Q(first_name__icontains=query)
            | Q(last_name__icontains=query)
        )
    if status == "active":
        accounts = accounts.filter(is_active=True)
    elif status == "inactive":
        accounts = accounts.filter(is_active=False)

    page_obj = Paginator(accounts, 15).get_page(request.GET.get("page"))
    return render(request, "control_plane/accounts/account_list.html", {
        "form": form,
        "page_obj": page_obj,
        "search_query": query,
        "status_filter": status,
        "filter_options": [
            {"value": "active", "label": "Active"},
            {"value": "inactive", "label": "Inactive"},
        ],
    })


@login_required
@profile_permission_required("manage_accounts")
@transaction.atomic
def account_edit_view(request, account_id):
    account = get_object_or_404(
        ControlPlaneUser.objects.select_for_update().filter(
            archived_at__isnull=True,
        ).select_related("auth_user").prefetch_related("profiles"),
        pk=account_id,
    )
    form = ControlPlaneUserForm(
        request.POST or None,
        account=account,
    )
    if request.method == "POST" and form.is_valid():
        if not form.errors:
            try:
                form.save(request.user)
            except IntegrityError:
                if not add_email_conflict_error(form, account.pk):
                    raise
            else:
                messages.success(request, f"Updated Control Plane account {user_identity(account.auth_user)['label']}.")
                return redirect("control_plane:account_list")

    permissions = effective_announcement_permissions(account.auth_user)
    return render(request, "control_plane/accounts/account_edit.html", {
        "account": account,
        "form": form,
        "announcement_permissions": ControlPlanePermission.objects.filter(
            code__in=permissions,
        ),
    })


@login_required
@profile_permission_required("manage_accounts")
@require_POST
@transaction.atomic
def account_toggle_active_view(request, account_id):
    account = get_object_or_404(
        ControlPlaneUser.objects.select_for_update().select_related("auth_user"),
        pk=account_id,
        archived_at__isnull=True,
    )
    if account.auth_user_id == request.user.pk:
        messages.error(request, "You cannot deactivate your own account.")
        return redirect("control_plane:account_list")

    deactivate = account.auth_user.is_active
    account.auth_user.is_active = not account.auth_user.is_active
    account.auth_user.save(update_fields=["is_active"])
    account.is_active = account.auth_user.is_active
    account.updated_by = request.user
    account._history_user = request.user
    account.save(update_fields=["is_active", "updated_by", "updated_at"])

    status_text = "deactivated" if deactivate else "reactivated"
    messages.success(request, f"{user_identity(account.auth_user)['label']} has been {status_text}.")
    return redirect("control_plane:account_list")


@login_required
@profile_permission_required("view_accounts")
@require_GET
def archived_accounts_view(request):
    query = request.GET.get("q", "").strip()
    accounts = ControlPlaneUser.objects.filter(archived_at__isnull=False).select_related(
        "auth_user",
    ).order_by("-archived_at", "-pk")
    if query:
        accounts = accounts.filter(
            Q(username__icontains=query) | Q(email__icontains=query)
            | Q(first_name__icontains=query) | Q(last_name__icontains=query)
        )
    return render(request, "control_plane/accounts/archived_accounts.html", {
        "page_obj": Paginator(accounts, 15).get_page(request.GET.get("page")),
        "search_query": query,
    })


@login_required
@profile_permission_required("manage_accounts")
@require_POST
@transaction.atomic
def account_archive_view(request, account_id):
    account = get_object_or_404(
        ControlPlaneUser.objects.select_for_update().select_related("auth_user"),
        pk=account_id, archived_at__isnull=True,
    )
    if account.is_active or account.auth_user.is_active:
        messages.error(request, "Deactivate the account before archiving it.")
    else:
        account.archived_at = timezone.now()
        account.updated_by = request.user
        account._history_user = request.user
        account.save(update_fields=["archived_at", "updated_by", "updated_at"])
        messages.success(request, f"Archived {user_identity(account.auth_user)['label']}.")
    return redirect("control_plane:account_list")


@login_required
@profile_permission_required("manage_accounts")
@require_POST
def account_restore_view(request, account_id):
    try:
        with transaction.atomic():
            account = get_object_or_404(
                ControlPlaneUser.objects.select_for_update().select_related("auth_user"),
                pk=account_id, archived_at__isnull=False,
            )
            validate_control_plane_email(account.email, account.pk)
            account.archived_at = None
            account.is_active = False
            account.updated_by = request.user
            account._history_user = request.user
            account.save(update_fields=["archived_at", "is_active", "updated_by", "updated_at"])
            account.auth_user.is_active = False
            account.auth_user.save(update_fields=["is_active"])
    except ValidationError:
        messages.error(request, "Unable to restore the account. Check its email address or contact an administrator.")
    except IntegrityError:
        try:
            validate_control_plane_email(account.email, account.pk)
        except ValidationError:
            messages.error(request, "Unable to restore the account. Check its email address or contact an administrator.")
        else:
            raise
    else:
        messages.success(request, f"Restored {user_identity(account.auth_user)['label']} as inactive.")
    return redirect("control_plane:archived_accounts")


@login_required
@transaction.atomic
def account_profile_view(request):
    account = ControlPlaneUser.objects.select_for_update().filter(auth_user=request.user).first()
    if account is None:
        raise Http404
    if account.archived_at or not account.is_active:
        raise Http404

    form = ControlPlaneSelfProfileForm(request.POST or None, instance=account)
    if request.method == "POST" and form.is_valid():
        try:
            with transaction.atomic():
                account = form.save(commit=False)
                account.updated_by = request.user
                account.save()
                auth_user = request.user
                auth_user.email = account.email
                auth_user.first_name = account.first_name
                auth_user.last_name = account.last_name
                auth_user.save(update_fields=["email", "first_name", "last_name"])
        except IntegrityError:
            if not add_email_conflict_error(form, account.pk):
                raise
        else:
            messages.success(request, "Your profile details were updated.")
            return redirect("control_plane:user_profile")

    return render(request, "control_plane/user_profile.html", {"form": form})


@login_required
def account_password_change_view(request):
    get_object_or_404(
        ControlPlaneUser,
        auth_user=request.user,
        is_active=True,
        archived_at__isnull=True,
    )
    form = PasswordChangeForm(request.user, request.POST or None)
    if request.method == "POST" and form.is_valid():
        user = form.save()
        update_session_auth_hash(request, user)
        messages.success(request, "Your password was updated.")
        return redirect("control_plane:user_profile")
    return render(request, "control_plane/password_change.html", {
        "form": form,
        "password_requirements": password_validators_help_texts(),
    })


@login_required
@profile_permission_by_method("view_profiles", "manage_accounts")
def profile_list_view(request):
    if request.method == "POST":
        return profile_create_view(request)
    profiles = ControlPlaneProfile.objects.prefetch_related("memberships").order_by("name")
    query = request.GET.get("q", "").strip()
    status = request.GET.get("status", "")
    if query:
        profiles = profiles.filter(Q(name__icontains=query) | Q(description__icontains=query))
    if status in ("active", "inactive"):
        profiles = profiles.filter(is_active=status == "active")
    return render(request, "control_plane/accounts/profile_list.html", {
        "page_obj": Paginator(profiles, 15).get_page(request.GET.get("page")),
        "search_query": query,
        "status_filter": status,
        "filter_options": [
            {"value": "active", "label": "Active"},
            {"value": "inactive", "label": "Inactive"},
        ],
    })


@login_required
@profile_permission_required("manage_accounts")
def profile_create_view(request):
    if request.method == "POST":
        form = ControlPlaneProfileForm(request.POST)
        if form.is_valid():
            profile = form.save(request.user)
            messages.success(request, f'Created access profile "{profile.name}".')
            return redirect("control_plane:profile_list")
    else:
        form = ControlPlaneProfileForm()
    return render(request, "control_plane/accounts/profile_create.html", {
        "form": form,
    })


@login_required
@profile_permission_required("manage_accounts")
def profile_edit_view(request, profile_id):
    profile = get_object_or_404(ControlPlaneProfile, pk=profile_id)
    grant_form = ControlPlaneProfileSourceAccessForm()
    save_profile = request.method == "POST" and request.POST.get("action") == "save_profile"
    form = ControlPlaneProfileForm(
        request.POST if save_profile else None,
        instance=profile,
    )
    if request.method == "POST":
        action = request.POST.get("action")
        if action == "save_profile" and form.is_valid():
            form.save(request.user)
            messages.success(request, f'Updated access profile "{profile.name}".')
            return redirect("control_plane:profile_edit", profile_id=profile.pk)
        if action == "add_source":
            grant_form = ControlPlaneProfileSourceAccessForm(request.POST)
            if grant_form.is_valid():
                grant, created = ControlPlaneProfileSourceAccess.objects.get_or_create(
                    profile=profile,
                    source=grant_form.cleaned_data["source"],
                    defaults={
                        "role": grant_form.cleaned_data["role"],
                        "created_by": request.user,
                        "updated_by": request.user,
                    },
                )
                if not created:
                    grant.role = grant_form.cleaned_data["role"]
                    grant.updated_by = request.user
                    grant.save(update_fields=["role", "updated_by"])
                messages.success(request, "Profile source access saved.")
                return redirect("control_plane:profile_edit", profile_id=profile.pk)

    grants = profile.source_access.select_related("source").order_by("source__name")
    return render(request, "control_plane/accounts/profile_edit.html", {
        "profile": profile,
        "form": form,
        "grant_form": grant_form,
        "grants": grants,
        "members": profile.memberships.select_related("user").order_by("user__username"),
    })


@login_required
@profile_permission_required("manage_accounts")
@require_POST
def profile_source_remove_view(request, profile_id, grant_id):
    grant = get_object_or_404(
        ControlPlaneProfileSourceAccess,
        pk=grant_id,
        profile_id=profile_id,
    )
    grant.delete()
    messages.success(request, "Profile source access removed.")
    return redirect("control_plane:profile_edit", profile_id=profile_id)


@login_required
@profile_permission_required("view_profiles")
@require_GET
def permission_list_view(request):
    query = request.GET.get("q", "").strip()
    permissions = ControlPlanePermission.objects.all()
    if query:
        permissions = permissions.filter(
            Q(name__icontains=query) | Q(code__icontains=query)
            | Q(category__icontains=query) | Q(description__icontains=query)
        )
    return render(request, "control_plane/accounts/permission_list.html", {
        "page_obj": Paginator(permissions, 15).get_page(request.GET.get("page")),
        "search_query": query,
    })
