# maskshift_functions.py
#
# REDACTED FOR PUBLIC GITHUB SHOWCASE
# The original Knorr-Bremse CAN message bit masks, byte offsets, and scaling
# conversions are confidential. Function names and output field names are kept
# so the ingestion architecture remains understandable without exposing the
# protected decoding logic.

REDACTED = "REDACTED"


def _redacted_fields(*field_names):
    return {field: REDACTED for field in field_names}


def extract0281(payload):
    _ = payload
    return _redacted_fields(
        "FS_WSP_M_Axle1_NOT_SCALED_TO_SPEED",
        "FS_WSP_M_Axle2_NOT_SCALED_TO_SPEED",
        "FS_WSP_M_Axle3_4_NOT_SCALED_TO_SPEED",
        "FS_WSP_M_Axle1_in_kph",
        "FS_WSP_M_Axle2_in_kph",
        "FS_WSP_M_Axle3_4_in_kph",
    )


def extract05c8(payload):
    _ = payload
    return _redacted_fields(
        "BCP_M_Axle1_NOT_SCALED_TO_BAR",
        "BCP_M_Axle2_NOT_SCALED_TO_BAR",
        "BCP_M_Axle3_NOT_SCALED_TO_BAR",
        "BCP_M_Axle1_in_bar",
        "BCP_M_Axle2_in_bar",
        "BCP_M_Axle3_in_bar",
    )


def extract00c9(payload):
    _ = payload
    return _redacted_fields(
        "BrakeDemand_Step1",
        "BrakeDemand_Step2",
        "Emergency_Brake",
        "Cabin_Active",
        "Forward",
        "Sander_On",
        "Reverse",
    )


def extract00c2(payload):
    _ = payload
    return _redacted_fields(
        "Traction",
        "Override",
        "Coding0",
        "Coding1",
        "Coding2",
    )


def extract05c1(payload):
    _ = payload
    return _redacted_fields(
        "WSP_Y_HV1_POP1",
        "WSP_Y_HV2_POP3",
        "WSP_Y_HV3_POP5",
        "WSP_Y_VV1_POP2",
        "WSP_Y_VV2_POP4",
        "WSP_Y_VV3_POP6",
        "TSC_S_BinaryReduction1",
        "TSC_S_BinaryReduction2",
        "TSC_S_BinaryReduction3",
        "TSC_S_BinaryReduction4",
        "WSP_R_TestRunActive",
        "WSP_R_Wheelset1Locked",
        "WSP_R_Wheelset2Locked",
        "WSP_R_Wheelset3Locked",
        "WSP_R_Wheelset4Locked",
    )


def extract02c2(payload):
    _ = payload
    return _redacted_fields(
        "Speed_5Kph_10Kph_1",
        "Speed_5Kph_10Kph_2",
        "Failure",
        "Wheel_spin",
        "Over_speed",
        "Wheel_slide",
    )


def extract0303(payload):
    _ = payload
    return _redacted_fields(
        "Tacho_NOT_SCALED_TO_MPH",
        "Pulse_train_NOT_SCALED_TO_MPH",
    )


def extract0601(payload):
    _ = payload
    return _redacted_fields(
        "EB01_2_DataValid",
        "WSP_C_DisplaySwVersion",
        "WSP_C_ErrorRequest",
        "WSP_C_MMIButtonPressed",
        "WSP_C_StartValveTestRunMMI",
        "WSP_F_SpeedDetectionDisturbed",
        "WSP_R_DisplayCodeValid",
        "WSP_R_EC2_DLGTrigger1",
        "WSP_R_EC2_DLGTrigger2",
        "WSP_R_EC2_DLGTrigger3",
        "WSP_R_MaintainNormalOperation",
        "WSP_R_ServiceModeAdmissable",
        "WSP_S_GroupFault",
        "WSP_S_NewErrorPresent",
        "WSP_S_SpeedThresholdMg",
        "WSP_S_TrackPulse",
    )


def extract0641(payload):
    _ = payload
    return _redacted_fields(
        "WSP_M_vWheelNotAdjusted1",
        "WSP_M_vWheelNotAdjusted2",
        "WSP_M_vWheelNotAdjusted3",
        "WSP_M_vWheelNotAdjusted4",
    )


def extract02c1(payload):
    _ = payload
    return _redacted_fields(
        "WSP_S_vTacho",
        "WSP_S_vTachoFreqOffset",
        "WSP_R_TestRunResult",
    )


def extract0608(payload):
    _ = payload
    return _redacted_fields(
        "MuRS_1",
        "MuRS_2",
    )


def extract0648(payload):
    _ = payload
    return _redacted_fields("MuRS_3_4")
