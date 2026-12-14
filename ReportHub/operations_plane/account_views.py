from uuid import uuid4

from django import forms
from django.contrib import messages
from django.contrib.auth import get_user_model, update_session_auth_hash
from django.contrib.auth.password_validation import validate_password
from django.core.exceptions import PermissionDenied
from django.db import transaction
from django.shortcuts import get_object_or_404, redirect, render
from django.views.decorators.http import require_http_methods, require_POST

from operations_plane.models import OperationsPermission, OperationsProfile, OperationsProfilePermissionAudit, OperationsUser
from operations_plane.views import _active_operations_user, operations_permission_required, operations_user_required


def grants(account):
    if not account.profile_id or not account.is_active or not account.auth_user.is_active:
        return set()
    return {permission.code for permission in account.profile.permissions.all()}


def manageable(profile, actor):
    return profile is None or (
        {permission.code for permission in profile.permissions.all()} <= grants(actor)
    )


def lock_administration(request, permission):
    list(OperationsProfile.objects.select_for_update().order_by('pk').values_list('pk', flat=True))
    actor = _active_operations_user(request.user)
    if not actor or not actor.has_permission(permission):
        raise PermissionDenied
    request.operations_user = actor


class ProfileForm(forms.ModelForm):
    permissions = forms.ModelMultipleChoiceField(
        queryset=OperationsPermission.objects.all(), required=False, widget=forms.CheckboxSelectMultiple,
    )

    class Meta:
        model = OperationsProfile
        fields = ['name', 'permissions']


class AccountForm(forms.ModelForm):
    password = forms.CharField(
        required=False, strip=False, widget=forms.PasswordInput,
        help_text='Required for new accounts; leave blank to keep the current password.',
    )

    class Meta:
        model = OperationsUser
        fields = ['username', 'email', 'first_name', 'last_name', 'profile', 'is_active']

    def __init__(self, *args, actor, **kwargs):
        self.actor = actor
        super().__init__(*args, **kwargs)
        self.fields['profile'].required = True
        self.fields['profile'].queryset = OperationsProfile.objects.filter(
            pk__in=[p.pk for p in OperationsProfile.objects.all() if manageable(p, actor)]
        )

    def clean(self):
        cleaned = super().clean()
        password = cleaned.get('password')
        if not password and not self.instance.pk:
            self.add_error('password', 'A password is required.')
        if password:
            user = get_user_model()(
                username=cleaned.get('username', ''), email=cleaned.get('email', ''),
                first_name=cleaned.get('first_name', ''), last_name=cleaned.get('last_name', ''),
            )
            try:
                validate_password(password, user)
            except forms.ValidationError as error:
                self.add_error('password', error)
        return cleaned


class PersonalAccountForm(forms.ModelForm):
    current_password = forms.CharField(required=False, strip=False, widget=forms.PasswordInput)
    new_password = forms.CharField(
        required=False, strip=False, widget=forms.PasswordInput,
        help_text='Leave the password fields blank to keep your current password.',
    )
    confirm_password = forms.CharField(required=False, strip=False, widget=forms.PasswordInput)

    class Meta:
        model = OperationsUser
        fields = ['email', 'first_name', 'last_name']

    def clean(self):
        cleaned = super().clean()
        current = cleaned.get('current_password')
        password = cleaned.get('new_password')
        confirm = cleaned.get('confirm_password')
        if current or password or confirm:
            if not current or not self.instance.auth_user.check_password(current):
                self.add_error('current_password', 'Current password is incorrect.')
            if not password:
                self.add_error('new_password', 'Enter a new password.')
            elif password != confirm:
                self.add_error('confirm_password', 'Passwords do not match.')
            else:
                candidate = get_user_model()(
                    username=self.instance.username, email=cleaned.get('email', ''),
                    first_name=cleaned.get('first_name', ''), last_name=cleaned.get('last_name', ''),
                )
                try:
                    validate_password(password, candidate)
                except forms.ValidationError as error:
                    self.add_error('new_password', error)
        return cleaned


@operations_user_required
@require_http_methods(['GET', 'POST'])
@transaction.atomic
def my_account(request):
    form = PersonalAccountForm(request.POST or None, instance=request.operations_user)
    if request.method == 'POST' and form.is_valid():
        account = form.save(commit=False)
        password = form.cleaned_data['new_password']
        if password:
            account.auth_user = get_user_model().objects.select_for_update().get(pk=account.auth_user_id)
            if not account.auth_user.check_password(form.cleaned_data['current_password']):
                form.add_error('current_password', 'Current password is incorrect.')
        if not form.errors:
            account.updated_by = request.user
            account.save()
            if password:
                account.auth_user.set_password(password)
                account.auth_user.save(update_fields=['password'])
                update_session_auth_hash(request, account.auth_user)
            messages.success(request, 'Your Operations account was updated.')
            return redirect('operations_plane:my_account')
    return render(request, 'operations_plane/administration/edit.html', {
        'operations_user': request.operations_user, 'form': form, 'title': 'My account',
        'is_self_profile': True,
    })


@operations_permission_required('accounts')
@require_http_methods(['GET', 'POST'])
def accounts(request):
    accounts = OperationsUser.objects.select_related('profile', 'auth_user').prefetch_related('profile__permissions')
    for account in accounts:
        account.can_manage = not hasattr(account.auth_user, 'control_plane_account') and manageable(account.profile, request.operations_user)
    return render(request, 'operations_plane/administration/accounts.html', {
        'operations_user': request.operations_user,
        'accounts': accounts,
    })


@operations_permission_required('accounts')
@require_http_methods(['GET', 'POST'])
@transaction.atomic
def account_edit(request, account_id=None):
    if request.method == 'POST':
        lock_administration(request, 'accounts')
    account = get_object_or_404(OperationsUser.objects.select_related('profile', 'auth_user'), pk=account_id) if account_id else OperationsUser()
    if account.pk and hasattr(account.auth_user, 'control_plane_account'):
        raise PermissionDenied
    if account.pk and not manageable(account.profile, request.operations_user):
        raise PermissionDenied
    form = AccountForm(request.POST or None, instance=account, actor=request.operations_user)
    if request.method == 'POST' and form.is_valid():
        with transaction.atomic():
            account = form.save(commit=False)
            if not account.pk:
                account.auth_user = get_user_model()(username=str(uuid4()), is_staff=False, is_superuser=False)
                account.created_by = request.user
            password = form.cleaned_data['password']
            if password:
                account.auth_user.set_password(password)
            account.auth_user.is_active = account.is_active
            account.auth_user.save()
            account.updated_by = request.user
            account.save()
            if password and account.auth_user_id == request.user.pk:
                update_session_auth_hash(request, account.auth_user)
        messages.success(request, 'Operations account saved.')
        return redirect('operations_plane:accounts')
    return render(request, 'operations_plane/administration/edit.html', {
        'operations_user': request.operations_user, 'form': form,
        'title': 'Edit account' if account_id else 'Create account',
    })


@operations_permission_required('profiles')
@require_http_methods(['GET'])
def profiles(request):
    profiles = OperationsProfile.objects.prefetch_related('permissions')
    for profile in profiles:
        profile.can_manage = manageable(profile, request.operations_user)
    return render(request, 'operations_plane/administration/profiles.html', {
        'operations_user': request.operations_user,
        'profiles': profiles,
    })


@operations_permission_required('profiles')
@require_http_methods(['GET', 'POST'])
@transaction.atomic
def profile_edit(request, profile_id=None):
    if request.method == 'POST':
        lock_administration(request, 'profiles')
    profile = get_object_or_404(OperationsProfile, pk=profile_id) if profile_id else OperationsProfile()
    if profile.pk and not manageable(profile, request.operations_user):
        raise PermissionDenied
    form = ProfileForm(request.POST or None, instance=profile)
    if request.method == 'POST' and form.is_valid():
        if not {permission.code for permission in form.cleaned_data['permissions']} <= grants(request.operations_user):
            raise PermissionDenied
        profile = form.save(commit=False)
        if not profile.pk:
            profile.created_by = request.user
        profile.updated_by = request.user
        profile.save()
        form.save_m2m()
        OperationsProfilePermissionAudit.objects.create(
            profile=profile, profile_name=profile.name, actor=request.user,
            permission_codes=sorted(permission.code for permission in form.cleaned_data['permissions']),
        )
        messages.success(request, 'Operations profile saved.')
        return redirect('operations_plane:profiles')
    return render(request, 'operations_plane/administration/edit.html', {
        'operations_user': request.operations_user, 'form': form,
        'title': 'Edit profile' if profile_id else 'Create profile',
    })


@operations_permission_required('profiles')
@require_POST
@transaction.atomic
def profile_delete(request, profile_id):
    lock_administration(request, 'profiles')
    profile = get_object_or_404(OperationsProfile, pk=profile_id)
    if not manageable(profile, request.operations_user):
        raise PermissionDenied
    if profile.users.exists():
        messages.error(request, 'A profile assigned to accounts cannot be deleted.')
    else:
        profile.delete()
        messages.success(request, 'Operations profile deleted.')
    return redirect('operations_plane:profiles')
