AMBULANCE_STATUSES = (
    "AVAILABLE",
    "DISPATCHED",
    "EN_ROUTE_TO_SCENE",
    "ARRIVED_AT_SCENE",
    "PATIENT_ONBOARD",
    "EN_ROUTE_TO_HOSPITAL",
    "AT_HOSPITAL",
    "RETURNING",
    "OUT_OF_SERVICE",
)

EMERGENCY_SEVERITIES = (
    "Low",
    "Medium",
    "High",
    "Critical"
)

HOSPITAL_STATUSES = (
    "Normal",
    "Busy",
    "High_Load",
    "Critical"
)

INCIDENT_TYPE = (
    "Traffic_Accident",
    "Cardiac_Emergency",
    "Fire_Injury",
    "Medical_Emergency",
    "Industrial_Accident",
    "Other"
)

DISPATCH_LIFECYCLE = (
    "Dispatched",
    "Departed",
    "Arrived_Scene",
    "Patient_Pickup",
    "Arrived_Hospital",
    "Completed"
)