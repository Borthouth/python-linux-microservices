from django.conf import settings
from operations_plane.models import OperationsPermission


def tailwind_cdn(request):
    account = getattr(request, 'operations_user', None)
    return {
        'operations_user': account,
        'operations_tailwind_cdn_enabled': settings.DEBUG,
        'operations_permissions': {
            key: bool(account and account.has_permission(key))
            for key in (OperationsPermission.objects.values_list('code', flat=True) if account else ())
        },
    }
