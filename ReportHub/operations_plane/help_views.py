from django.core.exceptions import PermissionDenied
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_http_methods

from help_center.access import operations_guides
from help_center.views import render_help
from operations_plane.views import _active_operations_user, operations_user_required


@operations_user_required
@never_cache
@require_http_methods(["GET", "POST"])
def help_view(request):
    def get_access():
        account = _active_operations_user(request.user)
        if account is None:
            raise PermissionDenied
        request.operations_user = account
        permissions = {
            permission.code for permission in account.profile.permissions.all()
        } if account.profile_id else set()
        guides = operations_guides(account)
        return guides, bool(guides) and {"view_ai", "run_ai"}.issubset(permissions)

    return render_help(request, "operations_plane/help.html", get_access)
