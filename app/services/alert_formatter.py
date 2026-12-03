from html import escape
from zoneinfo import ZoneInfo

from app.database.models import AlertEvent

MEXICO_CITY = ZoneInfo("America/Mexico_City")


def format_alert(event: AlertEvent, *, initial: bool = False) -> str:
    local_time = event.confirmed_at.astimezone(MEXICO_CITY)
    device = escape(" ".join(event.device_id.split())[:120], quote=False)
    classification = escape(event.classification, quote=False)
    if event.event_type == "recovery":
        heading = "🟢 <b>CONDICIÓN NORMAL RESTABLECIDA</b>"
        change = "<b>Cambio:</b> Agua turbia → Agua limpia"
        detail = "✅ Se ha confirmado la recuperación de la condición experimental."
    elif initial:
        heading = "🔴 <b>DETECCIÓN INICIAL DE TURBIDEZ</b>"
        change = "<b>Detección inicial:</b> Agua turbia (sin estado previo confirmado)"
        detail = "⚠️ Se ha confirmado una condición experimental de agua turbia."
    else:
        heading = "🔴 <b>ALERTA DE TURBIDEZ</b>"
        change = "<b>Cambio:</b> Agua limpia → Agua turbia"
        detail = "⚠️ Se ha confirmado una condición experimental de agua turbia."

    return (
        f"{heading}\n\n<b>Estado:</b> {classification}\n{change}\n\n"
        f"<b>Dispositivo:</b> {device}\n"
        f"<b>Turbidez cruda:</b> {event.turbidity_raw:d} ADC\n"
        f"<b>Turbidez filtrada:</b> {event.turbidity_filtered:.1f} ADC\n\n"
        f"<b>Fecha:</b> {local_time:%d/%m/%Y}\n"
        f"<b>Hora:</b> {local_time:%H:%M:%S} (Ciudad de México)\n\n"
        f"{detail}\n\n<i>Esta clasificación no determina la potabilidad del agua.</i>"
    )
