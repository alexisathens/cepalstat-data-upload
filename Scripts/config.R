# ---- Settings updated by hand ----
#
# Settings and assumptions that a person may need to review or change (a new data release, a new
# statistical yearbook, a new AI model version, a source's conversion factors) are kept here, so they
# are updated in one place. This file is loaded by utils.R, so every script that sources utils.R can
# use these settings. Fixed reference values are in the "Global variables" section of utils.R.
#
# Review these when a new yearbook or AI model version comes out, or when a source updates the
# assumptions recorded here (e.g. OLADE conversion factors).


## External reference files (Data/Tables/External/) ----
# Used by build_tables.R for the yearbook and profile flags in Data/indicator_metadata.xlsx.

yearbook_file  <- "AE2026-Indice-WEB-PDF.xlsx"   # statistical yearbook index; replace each year
yearbook_sheet <- "AE2026-HTML&PDF_ID"           # sheet with the CEPALSTAT indicator IDs
profile_file   <- "profile_data.xlsx"            # indicators in the country profiles


## Data years ----

# Last full calendar year (current year minus 1). Used as the cutoff for sources whose current-year
# data is incomplete, such as EM-DAT disasters. Replace with a fixed year (e.g. 2024L) if the previous
# year's data is also still incomplete.
last_complete_year <- as.integer(format(Sys.Date(), "%Y")) - 1L


## CEPALSTAT GDP series ----
# GDP indicators used as denominators (e.g. energy intensity, enterprises per unit of GDP), in millions
# of constant 2018 dollars. If CEPALSTAT changes the base year, also update the units in the metadata
# of the indicators that use them (see the external_ind column of Data/indicator_metadata.xlsx).

gdp_indicator_id             <- 2204  # Total annual GDP at constant prices in dollars
gdp_by_activity_indicator_id <- 2216  # Annual GDP by economic activity at constant prices in dollars
gdp_start_year               <- 1990  # first year of both GDP series


## FAOSTAT bulk files ----
# Downloaded to Data/Raw/fao/ by download_fao.R and read by process_fao.R. Each name is the object the
# data is loaded into in process_fao.R. Add a file here to download and read a new FAOSTAT dataset.

fao_bulk_files <- c(
  use   = "Inputs_LandUse_E_All_Data_(Normalized).zip",                 # land use (RL)
  clim  = "Environment_Temperature_change_E_All_Data_(Normalized).zip", # temperature change (ET)
  cover = "Environment_LandCover_E_All_Data_(Normalized).zip",          # land cover (LC)
  crop  = "Production_Crops_Livestock_E_All_Data_(Normalized).zip",     # crops and livestock products (QCL)
  fert  = "Inputs_FertilizersNutrient_E_All_Data_(Normalized).zip",     # fertilizers by nutrient (RFN)
  pest  = "Inputs_Pesticides_Use_E_All_Data_(Normalized).zip"           # pesticide use (RP)
)


## Metadata sheet defaults ----
# Used by finish_draft() in update_metadata_fn.R for the metadata sheet fields that aren't drafted by
# hand. They are added to every draft in Admin format, so change them here if an indicator needs
# different values (e.g. a series that isn't annual).

metadata_data_characteristics_es <- "Periodicidad: Anual / Cobertura: Nacional"
metadata_data_characteristics_en <- "Periodicity: Annual / Coverage: National"
metadata_decimals <- 2   # number of decimals displayed in CEPALSTAT queries


## AI model ----
# Used by update_metadata_fn.R to draft and translate indicator metadata.

ANTHROPIC_MODEL <- "claude-sonnet-4-6"


## OLADE energy conversion factors ----
# Used by process_olade.R (indicator 5860, proven reserves) to convert OLADE's physical units to terajoules.
# Source: OLACDE, Manual de Estadísticas Energéticas, Table 37 (unit equivalences) and Table 38 (calorific
# factors of OLACDE member countries, reference year 2009). Review if OLACDE publishes updated factors.

# Barrels of oil equivalent (bep) per terajoule (Table 37: 1 TJ = 172.2191 bep)
olade_bep_per_tj <- 172.2191

# Barrels of oil equivalent (bep) per physical unit (Table 38): per barrel of oil, per 1,000 m3 of natural
# gas and per tonne of coal (OLADE uses one coal factor per country, regardless of coal type).
# The "default" row applies to every country not listed; the countries listed have their own factor for
# at least one product. Country names must match CEPALSTAT's standard names (std_name in iso_codes.xlsx).
olade_bep_factors <- tribble(
  ~Country,                              ~Petroleum, ~`Natural gas`, ~Coal,
  "default",                             1.0015,     5.9806,         5.0439,
  "Brazil",                              1.0200,     6.1815,         3.4573,
  "Colombia",                            1.0000,     5.9881,         4.7101,
  "Costa Rica",                          0.9937,     5.9806,         5.2630,
  "Cuba",                                1.0015,     6.3604,         5.0439,
  "Mexico",                              1.0989,     7.6171,         3.4613,
  "Nicaragua",                           1.0059,     5.9806,         5.0439,
  "Peru",                                0.9973,     7.3556,         5.2601,
  "Uruguay",                             0.9969,     5.9806,         5.0439,
  "Venezuela (Bolivarian Republic of)",  1.1067,     7.5861,         5.2600
)
