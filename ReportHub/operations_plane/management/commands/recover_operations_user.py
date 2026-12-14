from getpass import getpass
from uuid import uuid4

from django.contrib.auth import get_user_model
from django.contrib.auth.password_validation import validate_password
from django.core.exceptions import ValidationError
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from operations_plane.models import OperationsPermission, OperationsProfile, OperationsProfilePermissionAudit, OperationsUser


class Command(BaseCommand):
    help = 'Create or recover an Operations account with a new full-access profile.'

    def add_arguments(self, parser):
        parser.add_argument('--username', required=True)

    def handle(self, *args, **options):
        username = options['username'].strip()
        if not username:
            raise CommandError('Username cannot be empty.')
        password = getpass('New password: ')
        if not password or password != getpass('New password (again): '):
            raise CommandError('Passwords must be nonempty and match.')
        with transaction.atomic():
            list(OperationsProfile.objects.select_for_update().order_by('pk').values_list('pk', flat=True))
            account = OperationsUser.objects.select_for_update().filter(username=username).select_related('auth_user').first()
            if account and hasattr(account.auth_user, 'control_plane_account'):
                raise CommandError('This account shares a Control Plane identity and cannot be recovered automatically.')
            user = account.auth_user if account else get_user_model()(username=str(uuid4()))
            try:
                validate_password(password, get_user_model()(
                    username=username,
                    email=account.email if account else '',
                    first_name=account.first_name if account else '',
                    last_name=account.last_name if account else '',
                ))
            except ValidationError as error:
                raise CommandError(' '.join(error.messages)) from error
            user.is_active = True
            user.set_password(password)
            user.save()
            profile = OperationsProfile.objects.create(
                name=f'Recovery {uuid4()}',
            )
            profile.permissions.set(OperationsPermission.objects.all())
            OperationsProfilePermissionAudit.objects.create(
                profile=profile, profile_name=profile.name,
                permission_codes=list(OperationsPermission.objects.order_by('code').values_list('code', flat=True)),
            )
            if account is None:
                account = OperationsUser(auth_user=user, username=username)
            account.is_active = True
            account.profile = profile
            account.save()
        self.stdout.write(self.style.SUCCESS(f'Recovered Operations account "{username}".'))
