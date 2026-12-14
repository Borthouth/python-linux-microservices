from control_plane.breadcrumbs import get_breadcrumbs_for_request
from control_plane.access import effective_profile_permissions

def breadcrumbs_processor(request):
    return {
        'breadcrumbs': get_breadcrumbs_for_request(request),
        'control_permissions': effective_profile_permissions(request.user),
    }