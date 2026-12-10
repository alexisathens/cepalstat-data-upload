# This script processes OLADE energy indicators using the automated process_indicator() function
# See data cleaning notes at: cepalstat-data-upload\Data\Raw\olade\energy_indicators_overview.xlsx

# ---- setup ----

library(here)
source(here("Scripts/utils.R"))
source(here("Scripts/process_indicator_fn.R"))

input_path <- ensure_dir(here("Data/Raw/olade"))

# stop with instructions if the cleaned OLADE files are missing
check_raw_file(
  paste0(input_path, "/", c("energy_production_clean.csv", "energy_import_clean.csv", "energy_export_clean.csv",
                            "energy_supply_clean.csv", "energy_consumption_clean.csv", "energy_consumption_sector_clean.csv",
                            "electricity_losses_clean.csv", "electricity_generation_clean.csv", "electricity_infra_clean.csv",
                            "reserves_clean.csv")),
  source = "OLADE",
  how = "Download the raw OLADE files following Scripts/instructions_olade.qmd, then run Scripts/format_olade.R to create these cleaned files."
)
# ---- read energy tables ----
# Maintained by hand in Data/Tables/energy_type_dim_crosswalk.xlsx (not rebuilt by build_tables.R)
crosswalk_path <- here("Data/Tables/energy_type_dim_crosswalk.xlsx")

# OLADE energy products -> CEPALSTAT labels for dimensions 44966 (primary/secondary) and 44959 (renewability)
energy_product_labels <- read_excel(crosswalk_path, sheet = "energy_product_labels")

# OLADE consumption sectors and CEPALSTAT economic activities (indicator 2216) -> CEPALSTAT labels for dimension 78134
energy_sector_labels <- read_excel(crosswalk_path, sheet = "energy_sector_labels")

# Built from OLACDE's Manual de Estadísticas Energéticas 2017 tables
conversions_path <- here("Data/Tables/energy_conversion_factors.xlsx")

# Factors to convert from physical units (bbl, m3, tons) to calorific values (kboe)
physical_factors <- read_excel(conversions_path, sheet = "table_38_calorific_factors")

physical_factors %<>% 
  select(Country, Petroleum, `Natural gas`, Coal) %>% 
  filter(!str_detect(Country, "Unit")) %>% 
  pivot_longer(cols = !Country, names_to = "Type", values_to = "factor")

data_reserves %>% distinct(Country) %>% anti_join(physical_factors %>% distinct(Country), by = "Country") # verify only LAC is missing

# Factors to convert from one calorific value (boe) to another (TJ)
unit_factors <- read_excel(conversions_path, sheet = "table_37_unit_conversion")
unit_factors %<>% rename(From = `From (1 unit)`)

boe_to_tj <- unit_factors %>% filter(From == "boe") %>% pull(TJ) # pull out conversion of interest
boe_to_tj # note that there's only 3 decimals of precision with this unit, which at a large scale can lose a lot of information

boe_per_tj <- unit_factors %>% filter(From == "TJ") %>% pull(boe) # same conversion but with better precision
boe_per_tj # prefer dividing by this unit to reach TJ


# ---- read downloaded files ----

data_prod <- read_csv(paste0(input_path, "/energy_production_clean.csv"))
data_import <- read_csv(paste0(input_path, "/energy_import_clean.csv"))
data_export <- read_csv(paste0(input_path, "/energy_export_clean.csv"))
data_supply <- read_csv(paste0(input_path, "/energy_supply_clean.csv"))
data_cons <- read_csv(paste0(input_path, "/energy_consumption_clean.csv"))
data_cons_sec <- read_csv(paste0(input_path, "/energy_consumption_sector_clean.csv"))
data_losses <- read_csv(paste0(input_path, "/electricity_losses_clean.csv"))
data_gen <- read_csv(paste0(input_path, "/electricity_generation_clean.csv"))
data_infra <- read_csv(paste0(input_path, "/electricity_infra_clean.csv"))
data_reserves <- read_csv(paste0(input_path, "/reserves_clean.csv"))


# ---- shared functions ----

# Shared no-op filter
filter_none <- function(data) data

# Combine data sets for autarky indicator
data_aut <- data_prod %>% 
  full_join(data_supply, by = c("Country", "Years", "Type"), suffix = c(".prod", ".supply"))

## Write common footnotes
footnotes_energy_subtotals <- list(
  "5896" = rows_where("Type", "Total primaries"),   # Includes the following energy resources: petroleum, natural gas, coal, hydroenergy, geothermal, nuclear, firewood, cane bagasse, wind, solar, ethanol, biodiesel, biogas, other biomass and other primary sources.
  "5897" = rows_where("Type", "Total secondaries")  # Includes the following energy resources: electricity, liquefied petroleum gas, gasoline/alcohol, kerosene/jet fuel, diesel oil, fuel oil, coke, charcoal, gases, other secondary and non-energy sources.
)

footnote_total_production <- list("62151" = rows_where("Type", "Total")) # Total corresponds to primary energy production only. Secondary energy production is excluded because it is produced from primary energy sources.
footnote_total_supply <- list("62153" = rows_where("Type", "Total")) # Total corresponds to primary energy production plus imports, exports, stock changes, unused energy, bunkers and transfers of both primary and secondary energy. Secondary energy production is not included, to avoid double-counting energy produced domestically from primary sources.
footnote_total_other <- list("62152" = rows_where("Type", "Total")) # Total corresponds to the sum of primary and secondary energy.
# Note other applies to imports, exports, and consumption indicators.


# ---- indicator 5860 — proven reserves ----

dim_config_5860 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "44966"),
  pub_col = c("208_name", "29117_name", "44966_name")
)

filter_5860 <- function(data) {
  data %<>% 
    filter(Category == "Proven") %>% 
    select(-Category, -Location, -Subtype) %>% 
    rename(Type = Source) %>% 
    filter(Type != "Natural gas liquids") # drop natural gas liquids since this is a category we don't track in CEPALSTAT
}

transform_5860 <- function(data) {
  res <- data %>% 
    # merge CEPALSTAT energy labels
    rename(olade_label = Type) %>% 
    left_join(energy_product_labels %>% select(olade_label, dim_label_en),
              by = "olade_label") %>% 
    # keep OLADE subtotals and totals (since Total can't be calculated directly from data)
    mutate(Type = ifelse(is.na(dim_label_en), olade_label, dim_label_en)) %>% 
    select(Country, Years, Type, Unit, value)
  
  # get units onto base scale (matching physical conversions- t/bbl/10^3 m3)
  res %<>% 
    mutate(base_unit = case_when(
      Unit == "10^6 t" ~ "t",
      Unit == "10^9 m3" ~ "10^3 m3",
      Unit == "10^6 bbl" ~ "bbl",
      TRUE ~ ""
    )) %>% 
    mutate(base_value = value * 10^6)
  
  # convert all physical units to common boe
  res %<>% 
    left_join(physical_factors, by = c("Country", "Type")) %>%
    # LAC is missing conversion factor - rebuild as sum of countries using their specific conversions
    filter(!Country %in% c("Latin America and the Caribbean")) %>%
    # use factor to convert physical units (tonnes, barrels, 10^3 m3) to boe
    mutate(boe = base_value * as.numeric(factor))
  
  # convert boe to XJ
  res %<>% 
    # mutate(Tj = boe * boe_to_tj) %>% # 
    mutate(TJ = boe / boe_per_tj) %>%  # prefer this calculation because of better precision with the TJ conversion
    mutate(value = TJ / 1e6) # convert from terajoules to exajoules
  
  # clean up
  res %<>% 
    group_by(Country, Years, Type) %>% 
    summarize(value = sum(value, na.rm = TRUE), .groups = "drop")
  
  # create total row
  total_res <- res %>% 
    group_by(Country, Years) %>% 
    summarize(value = sum(value, na.rm = TRUE), .groups = "drop") %>% 
    mutate(Type = "Total") %>% 
    relocate(value, .after = Type)
  
  # combine total row
  res %>% 
    bind_rows(total_res)
}

footnote_5860 <- list("62155" = rows_where("Type", "Total"))
#62155 - Total corresponds to the sum of proven reserves of petroleum, natural gas and coal.

spec_5860 <- indicator_spec(
  indicator_id = 5860,
  data = data_reserves,
  dim_config = dim_config_5860,
  filter_data = filter_5860,
  transform_data = transform_5860,
  calculate_regional = calculate_regional_sum, # LAC had no specific physical conversion factor, so sum country converted totals to reach LAC TJ total
  define_source = define_source_olade_w_cepal_calcs,
  footnotes = footnote_5860
)

# ---- indicator 5672 — energy production ----

dim_config_5672 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "44966"),
  pub_col = c("208_name", "29117_name", "44966_name")
)

transform_5672 <- function(data) {
  data %>% 
    # merge CEPALSTAT energy labels
    rename(olade_label = Type) %>% 
    left_join(energy_product_labels %>% select(olade_label, dim_label_en),
              by = "olade_label") %>% 
    # keep OLADE subtotals and totals (since Total can't be calculated directly from data)
    mutate(dim_label_en = ifelse(is.na(dim_label_en), olade_label, dim_label_en)) %>% 
    # summarize by energy type (e.g. gasoline with and without ethanol are both "Gasoline/alcohol")
    group_by(Country, Years, dim_label_en) %>% 
    summarize(value = sum(value, na.rm = TRUE), .groups = "drop") %>% 
    mutate(value = value / 1e12) %>% # convert from joules to terajoules
    rename(Type = dim_label_en)
}

spec_5672 <- indicator_spec(
  indicator_id = 5672,
  data = data_prod,
  dim_config = dim_config_5672,
  filter_data = filter_none,
  transform_data = transform_5672,
  calculate_regional = maintain_regional, # keep source LAC data from OLADE
  footnotes = c(footnotes_energy_subtotals, footnote_total_production)
)


# ---- indicator 5861 — energy imports ----

dim_config_5861 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "44966"),
  pub_col = c("208_name", "29117_name", "44966_name")
)

transform_5861 <- function(data) {
  data %>% 
    # merge CEPALSTAT energy labels
    rename(olade_label = Type) %>% 
    left_join(energy_product_labels %>% select(olade_label, dim_label_en),
              by = "olade_label") %>% 
    # keep OLADE subtotals and totals (since Total can't be calculated directly from data)
    mutate(dim_label_en = ifelse(is.na(dim_label_en), olade_label, dim_label_en)) %>% 
    # summarize by energy type (e.g. gasoline with and without ethanol are both "Gasoline/alcohol")
    group_by(Country, Years, dim_label_en) %>% 
    summarize(value = sum(value, na.rm = TRUE), .groups = "drop") %>% 
    mutate(value = value / 1e12) %>% # convert from joules to terajoules
    rename(Type = dim_label_en)
}

spec_5861 <- indicator_spec(
  indicator_id = 5861,
  data = data_import,
  dim_config = dim_config_5861,
  filter_data = filter_none,
  transform_data = transform_5861,
  calculate_regional = maintain_regional, # keep source LAC data from OLADE
  footnotes = c(footnotes_energy_subtotals, footnote_total_other),
  define_source = define_source_olade,
  new_indicator = TRUE
)

# ---- indicator 5862 — energy exports ----

dim_config_5862 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "44966"),
  pub_col = c("208_name", "29117_name", "44966_name")
)

transform_5862 <- function(data) {
  data %>% 
    # merge CEPALSTAT energy labels
    rename(olade_label = Type) %>% 
    left_join(energy_product_labels %>% select(olade_label, dim_label_en),
              by = "olade_label") %>% 
    # keep OLADE subtotals and totals (since Total can't be calculated directly from data)
    mutate(dim_label_en = ifelse(is.na(dim_label_en), olade_label, dim_label_en)) %>% 
    # summarize by energy type (e.g. gasoline with and without ethanol are both "Gasoline/alcohol")
    group_by(Country, Years, dim_label_en) %>% 
    summarize(value = sum(value, na.rm = TRUE), .groups = "drop") %>% 
    mutate(value = value / 1e12) %>% # convert from joules to terajoules
    rename(Type = dim_label_en)
}

spec_5862 <- indicator_spec(
  indicator_id = 5862,
  data = data_export,
  dim_config = dim_config_5862,
  filter_data = filter_none,
  transform_data = transform_5862,
  calculate_regional = maintain_regional, # keep source LAC data from OLADE
  footnotes = c(footnotes_energy_subtotals, footnote_total_other),
  define_source = define_source_olade,
  new_indicator = TRUE
)


# ---- indicator 2487 — primary and secondary energy supply ----

dim_config_2487 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "44966"),
  pub_col = c("208_name", "29117_name", "44966_name")
)

transform_2487 <- function(data) {
  data %>% 
    # merge CEPALSTAT energy labels
    rename(olade_label = Type) %>% 
    left_join(energy_product_labels %>% select(olade_label, dim_label_en),
              by = "olade_label") %>% 
    # keep OLADE subtotals and totals (since Total can't be calculated directly from data)
    mutate(dim_label_en = ifelse(is.na(dim_label_en), olade_label, dim_label_en)) %>% 
    # summarize by energy type (e.g. gasoline with and without ethanol are both "Gasoline/alcohol")
    group_by(Country, Years, dim_label_en) %>% 
    summarize(value = sum(value, na.rm = TRUE), .groups = "drop") %>% 
    mutate(value = value / 1e12) %>% # convert from joules to terajoules
    rename(Type = dim_label_en)
}

spec_2487 <- indicator_spec(
  indicator_id = 2487,
  data = data_supply,
  dim_config = dim_config_2487,
  filter_data = filter_none,
  transform_data = transform_2487,
  calculate_regional = maintain_regional, # keep source LAC data from OLADE
  footnotes = c(footnotes_energy_subtotals, footnote_total_supply)
)

# ---- indicator 5730 — final energy consumption ----

dim_config_5730 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "44966"),
  pub_col = c("208_name", "29117_name", "44966_name")
)

transform_5730 <- function(data) {
  data %>% 
    # merge CEPALSTAT energy labels
    rename(olade_label = Type) %>% 
    left_join(energy_product_labels %>% select(olade_label, dim_label_en),
              by = "olade_label") %>% 
    # keep OLADE subtotals and totals (since Total can't be calculated directly from data)
    mutate(dim_label_en = ifelse(is.na(dim_label_en), olade_label, dim_label_en)) %>% 
    # summarize by energy type (e.g. gasoline with and without ethanol are both "Gasoline/alcohol")
    group_by(Country, Years, dim_label_en) %>% 
    summarize(value = sum(value, na.rm = TRUE), .groups = "drop") %>% 
    mutate(value = value / 1e12) %>% # convert from joules to terajoules
    rename(Type = dim_label_en)
}

spec_5730 <- indicator_spec(
  indicator_id = 5730,
  data = data_cons,
  dim_config = dim_config_5730,
  filter_data = filter_none,
  transform_data = transform_5730,
  calculate_regional = maintain_regional, # keep source LAC data from OLADE
  footnotes = c(footnotes_energy_subtotals, footnote_total_other)
)

# ---- indicator 5864 — energy autarky (production / supply) ----

dim_config_5864 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "44966"),
  pub_col = c("208_name", "29117_name", "44966_name")
)

# Indicator-specific cleaning decisions:
# Autarky = primary energy production / total energy supply (OLADE's definition). OLADE's production
# "Total" counts only primary energy, while total supply also includes trade, stock changes, bunkers
# and transfers of secondary products, so the index shows whether domestic primary production covers
# the country's total energy requirement. Greater than 1: net exporter; less than 1: net importer.
# (1) "Total primaries" and "Total secondaries" are dropped: their denominators leave out trade in
#     secondary products (e.g. imported diesel), so they don't measure the same concept as the Total.
# (2) By product, the index is kept only for petroleum, natural gas and coal, which account for nearly
#     all primary energy trade in the region. Most other primary sources (hydro, geothermal, wind, solar)
#     are used where they're produced, so production equals supply and the index is always about 1.
# (3) Secondary products are excluded: their ratio shows how far domestic refineries and power plants
#     cover domestic use (even when they run on imported crude), not self-sufficiency.
# Products with zero or negative supply (all output exported, transferred or unused) are not calculated.

transform_5864 <- function(data) {
  aut <- data %>% 
    # merge CEPALSTAT energy labels
    rename(olade_label = Type) %>% 
    left_join(energy_product_labels %>% select(olade_label, dim_label_en),
              by = "olade_label") %>% 
    # keep OLADE subtotals and totals (since Total can't be calculated directly from data)
    mutate(Type = ifelse(is.na(dim_label_en), olade_label, dim_label_en)) %>% 
    # summarize by energy type (e.g. gasoline with and without ethanol are both "Gasoline/alcohol")
    group_by(Country, Years, Type) %>% 
    summarize(value.prod = sum(value.prod, na.rm = TRUE), 
              value.supply = sum(value.supply, na.rm = TRUE), 
              .groups = "drop")
  
  aut %>% 
    filter(Type %in% c("Petroleum", "Natural gas", "Coal", "Total")) %>% 
    filter(value.supply > 0) %>% 
    mutate(value = value.prod / value.supply) %>%
    select(Country, Years, Type, value)
}

footnote_5864 <- list("62154" = rows_where("Type", "Total"))
#62154 - Total corresponds to primary energy production divided by total energy supply. It measures the overall energy self-sufficiency of a country or region, since it covers all energy sources, not only the fossil fuels shown.

spec_5864 <- indicator_spec(
  indicator_id = 5864,
  data = data_aut,
  dim_config = dim_config_5864,
  filter_data = filter_none,
  transform_data = transform_5864,
  calculate_regional = maintain_regional, # keep source LAC data from OLADE
  define_source = define_source_olade_w_cepal_calcs,
  footnotes = footnote_5864,
  new_indicator = TRUE
)

# ---- indicator 2486 — primary energy supply from renewable and non-renewable sources, by type of energy ----

dim_config_2486 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "44959"),
  pub_col = c("208_name", "29117_name", "44959_name")
)

transform_2486 <- function(data) {
  data %<>% 
    # merge CEPALSTAT energy labels
    rename(olade_label = Type) %>% 
    left_join(energy_product_labels %>% select(olade_label, dim_label_en, order, renewable, clean),
              by = "olade_label") %>% 
    # create clean/renewable groupings
    filter(order == "Primary") %>% 
    mutate(cat = ifelse(is.na(renewable), "Non-renewable energy",
                        ifelse(is.na(clean), "Renewable energy not clean", "Clean renewable energy"))) %>%
    # summarize to country-year-type level
    group_by(Country, Years, dim_label_en, cat) %>% 
    summarize(value = sum(value, na.rm = TRUE), .groups = "drop")
  
  # create category sub-totals
  subtotals <- data %>% 
    group_by(Country, Years, cat) %>% 
    summarize(value = sum(value, na.rm = TRUE), .groups = "drop") %>% 
    rename(dim_label_en = cat)
  
  # join together and format
  data %>% 
    select(-cat) %>% 
    bind_rows(subtotals) %>% 
    mutate(value = value / 1e12) %>% # convert from joules to terajoules
    mutate(dim_label_en = ifelse(dim_label_en == "Other primary", "Other clean", dim_label_en)) %>% # adjust one label for this dimension
    rename(Type = dim_label_en) %>% 
    filter(!is.na(value))
}

spec_2486 <- indicator_spec(
  indicator_id = 2486,
  data = data_supply,
  dim_config = dim_config_2486,
  filter_data = filter_none,
  transform_data = transform_2486,
  calculate_regional = maintain_regional # keep source LAC data from OLADE
)

# ---- indicator 3154 — renewable energy share of primary energy supply ----

dim_config_3154 <- tibble(
  data_col = c("Country", "Years"),
  dim_id = c("208", "29117"),
  pub_col = c("208_name", "29117_name")
)

transform_3154 <- function(data) {
  data %>% 
    # merge CEPALSTAT energy labels
    rename(olade_label = Type) %>% 
    left_join(energy_product_labels %>% select(olade_label, dim_label_en, renewable),
              by = "olade_label") %>% 
    # keep OLADE subtotals and totals (since Total can't be calculated directly from data)
    mutate(dim_label_en = ifelse(is.na(dim_label_en), olade_label, dim_label_en)) %>% 
    # filter on renewables or total primaries
    filter(dim_label_en == "Total primaries" | renewable == "Y") %>% 
    mutate(renewable = ifelse(!is.na(renewable), "Renewable", "Total")) %>%
    # calculate renewable share of total primary energy
    group_by(Country, Years, renewable) %>%
    summarize(value = sum_or_na(value), .groups = "drop") %>%
    pivot_wider(names_from = renewable) %>%
    mutate(value = Renewable / Total * 100) %>%
    select(Country, Years, value) %>%
    filter(!is.na(value))
}

spec_3154 <- indicator_spec(
  indicator_id = 3154,
  data = data_supply,
  dim_config = dim_config_3154,
  filter_data = filter_none,
  transform_data = transform_3154,
  calculate_regional = maintain_regional # keep source LAC data from OLADE
)

# ---- indicator 4236 — composition of renewable primary energy supply, by type of energy ----

dim_config_4236 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "44959"),
  pub_col = c("208_name", "29117_name", "44959_name")
)

transform_4236 <- function(data) {
  data %>% 
    # merge CEPALSTAT energy labels
    rename(olade_label = Type) %>% 
    left_join(energy_product_labels %>% select(olade_label, dim_label_en, renewable),
              by = "olade_label") %>% 
    filter(renewable == "Y") %>% 
    # Calculate share of renewable primary energy, broken out by type
    group_by(Country, Years) %>%
    mutate(total = sum(value, na.rm = TRUE)) %>%
    ungroup() %>% 
    mutate(share = round(value / total * 100, 1)) %>%
    mutate(dim_label_en = ifelse(dim_label_en == "Other primary", "Other clean", dim_label_en)) %>% # adjust one label for this dimension
    select(Country, Years, dim_label_en, share) %>%
    rename(Type = dim_label_en, value = share) %>%
    filter(!is.na(value))
}

spec_4236 <- indicator_spec(
  indicator_id = 4236,
  data = data_supply,
  dim_config = dim_config_4236,
  filter_data = filter_none,
  transform_data = transform_4236,
  calculate_regional = maintain_regional # keep source LAC data from OLADE
)

# ---- indicator 4174 — energy intensity (primary energy supply / GDP) ----

dim_config_4174 <- tibble(
  data_col = c("Country", "Years"),
  dim_id = c("208", "29117"),
  pub_col = c("208_name", "29117_name")
)

filter_4174 <- function(data) {
  data %>%
    filter(Type == "Total primaries") %>%
    select(-Type)
}

transform_4174 <- function(data) {
  # Obtain PIB data from CEPALSTAT
  # 2204 - Total Annual Gross Domestic Product (GDP) at constant prices in (2018) dolllars
  pib <- call.data(id.indicator = gdp_indicator_id) %>% as_tibble()
  
  pib %<>%
    mutate(Years = as.numeric(Years)) %>%
    select(Country, Years, pib = Value)
  
  # Join PIB data and calculate energy intensity
  data %>%
    left_join(pib, by = c("Country", "Years")) %>%
    filter(as.numeric(Years) >= gdp_start_year) %>% # this is the start of the pib series
    mutate(value = value / 1e12) %>% # convert from joules to terajoules
    rename(supply = value) %>%
    mutate(value = supply / pib) %>%
    select(Country, Years, value) %>%
    filter(!is.na(value))
}

spec_4174 <- indicator_spec(
  indicator_id = 4174,
  data = data_supply,
  dim_config = dim_config_4174,
  filter_data = filter_4174,
  transform_data = transform_4174,
  calculate_regional = maintain_regional # keep source LAC data from OLADE
)

# ---- indicator 4183 — change in energy intensity (primary energy supply / GDP) ----

dim_config_4183 <- tibble(
  data_col = c("Country", "Years"),
  dim_id = c("208", "29117"),
  pub_col = c("208_name", "29117_name")
)

filter_4183 <- function(data) {
  data %>%
    filter(Type == "Total primaries") %>%
    select(-Type)
}

transform_4183 <- function(data) {
  # Obtain PIB data from CEPALSTAT
  # 2204 - Total Annual Gross Domestic Product (GDP) at constant prices in (2018) dollars (millions)
  pib <- call.data(id.indicator = gdp_indicator_id) %>% as_tibble()
  
  pib %<>%
    mutate(Years = as.numeric(Years)) %>%
    select(Country, Years, pib = Value)
  
  # Join GDP data and calculate energy intensity
  data %<>%
    left_join(pib, by = c("Country", "Years")) %>%
    filter(as.numeric(Years) >= gdp_start_year) %>% # this is the start of the pib series
    mutate(value = value / 1e12) %>% # convert from joules to terajoules
    rename(supply = value) %>%
    mutate(value = supply / pib) %>%
    select(Country, Years, value) %>%
    filter(!is.na(value))
  
  # Calculate variation rate: ((Mt - Mt-1) / Mt-1) * 100
  data %>%
    arrange(Country, Years) %>%
    group_by(Country) %>%
    mutate(
      value_prev = lag(value),
      value = ((value - value_prev) / value_prev) * 100
    ) %>%
    ungroup() %>%
    select(Country, Years, value) %>%
    filter(!is.na(value))
}

spec_4183 <- indicator_spec(
  indicator_id = 4183,
  data = data_supply,
  dim_config = dim_config_4183,
  filter_data = filter_4183,
  transform_data = transform_4183,
  calculate_regional = maintain_regional, # keep source LAC data from OLADE
  define_source = define_source_olade_w_cepal_calcs
)


# ---- indicator 2023 — energy intensity (final energy consumption / GDP) ----

dim_config_2023 <- tibble(
  data_col = c("Country", "Years"),
  dim_id = c("208", "29117"),
  pub_col = c("208_name", "29117_name")
)

filter_2023 <- function(data) {
  data %>%
    filter(Type == "Total") %>%
    select(-Type)
}

transform_2023 <- function(data) {
  # Obtain PIB data from CEPALSTAT
  # 2204 - Total Annual Gross Domestic Product (GDP) at constant prices in (2018) dolllars
  pib <- call.data(id.indicator = gdp_indicator_id) %>% as_tibble()
  
  pib %<>%
    mutate(Years = as.numeric(Years)) %>%
    select(Country, Years, pib = Value)
  
  # Join PIB data and calculate energy intensity
  data %>%
    left_join(pib, by = c("Country", "Years")) %>%
    filter(as.numeric(Years) >= gdp_start_year) %>% # this is the start of the pib series
    mutate(value = value / 1e12) %>% # convert from joules to terajoules
    rename(cons = value) %>%
    mutate(value = cons / pib) %>%
    select(Country, Years, value) %>%
    filter(!is.na(value))
}

spec_2023 <- indicator_spec(
  indicator_id = 2023,
  data = data_cons,
  dim_config = dim_config_2023,
  filter_data = filter_2023,
  transform_data = transform_2023,
  calculate_regional = maintain_regional # keep source LAC data from OLADE
)

# ---- indicator 4184 — change in energy intensity (final energy consumption / GDP) ----

dim_config_4184 <- tibble(
  data_col = c("Country", "Years"),
  dim_id = c("208", "29117"),
  pub_col = c("208_name", "29117_name")
)

filter_4184 <- function(data) {
  data %>%
    filter(Type == "Total") %>%
    select(-Type)
}

transform_4184 <- function(data) {
  # Obtain PIB data from CEPALSTAT
  # 2204 - Total Annual Gross Domestic Product (GDP) at constant prices in (2018) dollars
  pib <- call.data(id.indicator = gdp_indicator_id) %>% as_tibble()
  
  pib %<>%
    mutate(Years = as.numeric(Years)) %>%
    select(Country, Years, pib = Value)
  
  # Join PIB data and calculate energy intensity
  data %<>%
    left_join(pib, by = c("Country", "Years")) %>%
    filter(as.numeric(Years) >= gdp_start_year) %>% # this is the start of the pib series
    mutate(value = value / 1e12) %>% # convert from joules to terajoules
    rename(cons = value) %>%
    mutate(value = cons / pib) %>%
    select(Country, Years, value) %>%
    filter(!is.na(value))
  
  # Calculate variation rate: ((Mt - Mt-1) / Mt-1) * 100
  data %>%
    arrange(Country, Years) %>%
    group_by(Country) %>%
    mutate(
      value_prev = lag(value),
      value = ((value - value_prev) / value_prev) * 100
    ) %>%
    ungroup() %>%
    select(Country, Years, value) %>%
    filter(!is.na(value))
}

spec_4184 <- indicator_spec(
  indicator_id = 4184,
  data = data_cons,
  dim_config = dim_config_4184,
  filter_data = filter_4184,
  transform_data = transform_4184,
  calculate_regional = maintain_regional, # keep source LAC data from OLADE
  define_source = define_source_olade_w_cepal_calcs
)

# ---- indicator 4243 — energy intensity (final energy consumption / GDP), by economic activity ----

dim_config_4243 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "78134"),
  pub_col = c("208_name", "29117_name", "78134_name")
)

filter_4243 <- function(data) {
  data %<>%
    filter(Years >= gdp_start_year) %>%  # remove data before the start of the GDP by activity series
    filter(Type != "Residential") # olade classifies sectors by consumption and so includes residential use; cepalstat calculates gdp by production and so doesn't include
}

transform_4243 <- function(data) {
  data %<>% 
    left_join(energy_sector_labels %>% distinct(olade_label, dim_label), by = c("Type" = "olade_label")) %>% 
    group_by(Country, Years, dim_label) %>% 
    summarize(cons = sum(value, na.rm = TRUE), .groups = "drop")
  
  # Obtain GDP by economic activity from CEPALSTAT (indicator 2216)
  pib_sector <- call.data(id.indicator = gdp_by_activity_indicator_id) %>% as_tibble()
  # 2216 - Annual Gross Domestic Product (GDP) by activity at constant prices in dollars (Millions of dollars, 2018$)
  
  pib_sector %<>% 
    distinct(Country, Years, Type = Rubro__Sector_Cuentas_nacionales_anuales, Value) %>% # there are currently exact duplicates in cepalstat, take distinct values until this is fixed (issue confirmed by Patricia)
    left_join(energy_sector_labels %>% distinct(econ_label, dim_label), by = c("Type" = "econ_label")) %>% 
    group_by(Country, Years, dim_label) %>% 
    summarize(pib = sum(Value, na.rm = TRUE), .groups = "drop") %>% 
    filter(!is.na(dim_label)) %>%   # remove extra econ categories
    mutate(Years = as.numeric(Years))
  
  data %>% 
    left_join(pib_sector, by = c("Country", "Years", "dim_label")) %>% 
    mutate(cons = cons / 1e12) %>% # convert from joules to terajoules
    mutate(value = cons / pib) %>% 
    rename(Type = dim_label) %>% 
    select(-cons, -pib) %>% 
    filter(!is.na(value))
}

spec_4243 <- indicator_spec(
  indicator_id = 4243,
  data = data_cons_sec,
  dim_config = dim_config_4243,
  filter_data = filter_4243,
  transform_data = transform_4243,
  calculate_regional = maintain_regional # keep source LAC data from OLADE
)

# ---- indicator 4150 — installed electricity-generating capacity ----

dim_config_4150 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "77605"),
  pub_col = c("208_name", "29117_name", "77605_name")
)

filter_4150 <- function(data) {
  data %>%
    filter(Years >= 2000) %>% # more complete series begins in 2000
    mutate(Type = case_when(
      Type == "Hidro" ~ "Hidroeléctrica",
      Type == "Térmica no renovable (combustión)" ~ "Térmica no renovable",
      Type == "Térmica renovable (combustión)" ~ "Térmica renovable",
      TRUE ~ Type
    ))
}

transform_4150 <- function(data) {
  data %>% 
    mutate(Type = case_when( # format labels
      Type == "Hydro" ~ "Hydroelectric",
      Type == "Non-renewable thermal (combustion)" ~ "Non-renewable Thermal",
      Type == "Renewable thermal (combustion)" ~ "Renewable Thermal",
      TRUE ~ Type
    )) %>% 
    bind_rows(
      group_by(., Country, Years) %>%  # Create summary row
        summarize(value = sum(value, na.rm = TRUE), .groups = "drop") %>%
        mutate(Type = "Total")) %>%
    arrange(Country, Years, Type)
}

spec_4150 <- indicator_spec(
  indicator_id = 4150,
  data = data_infra,
  dim_config = dim_config_4150,
  filter_data = filter_4150,
  transform_data = transform_4150,
  calculate_regional = maintain_regional # keep source LAC data from OLADE
)

# ---- indicator 1755 — installed electricity-generating capacity (historical series) ----

# This OLADE series runs from 1970 to 2015. The data shows the total electrical capacity for countries.
# This series was replaced by indicator 4150 — Installed capacity for producing electricity, by source, which includes more detailed data.

# ---- indicator 1754 — electricity consumption ----

dim_config_1754 <- tibble(
  data_col = c("Country", "Years"),
  dim_id = c("208", "29117"),
  pub_col = c("208_name", "29117_name")
)

filter_1754 <- function(data) {
  data %>%
    filter(Type == "Electricity") %>% 
    select(-Type)
}

transform_1754 <- function(data) {
  data %>% 
    mutate(value = value / 3.6e12) # convert from joules to GWh
}

spec_1754 <- indicator_spec(
  indicator_id = 1754,
  data = data_cons,
  dim_config = dim_config_1754,
  filter_data = filter_1754,
  transform_data = transform_1754,
  calculate_regional = maintain_regional # keep source LAC data from OLADE
)

# ---- indicator 4234 — electricity losses ----

dim_config_4234 <- tibble(
  data_col = c("Country", "Years"),
  dim_id = c("208", "29117"),
  pub_col = c("208_name", "29117_name")
)

filter_4234 <- function(data) {
  data %>%
    filter(Type == "Electricity") %>% 
    select(-Type)
}

transform_4234 <- function(data) {
  data
  # note this data source is in its original units (GWh), so no need to convert anything
}

spec_4234 <- indicator_spec(
  indicator_id = 4234,
  data = data_losses,
  dim_config = dim_config_4234,
  filter_data = filter_4234,
  transform_data = transform_4234,
  calculate_regional = maintain_regional # keep source LAC data from OLADE
)

# ---- indicator 4235 - proportion of electricity losses ----

dim_config_4235 <- tibble(
  data_col = c("Country", "Years"),
  dim_id = c("208", "29117"),
  pub_col = c("208_name", "29117_name")
)

filter_4235 <- function(data) {
  data %>%
    filter(Type == "Electricity") %>% 
    select(-Type)
}

transform_4235 <- function(data) {
  data %<>% 
    mutate(supply = value / 3.6e12) %>%  # convert from joules to GWh
    select(-value)
  
  losses <- data_losses
  
  losses %<>% 
    filter(Type == "Electricity") %>% 
    select(-Type) %>% 
    rename(losses = value)
  
  data %>% 
    full_join(losses, by = c("Country", "Years")) %>% 
    mutate(value = losses / supply * 100) %>% 
    filter(!is.na(value)) %>% 
    select(-supply, -losses)
}

spec_4235 <- indicator_spec(
  indicator_id = 4235,
  data = data_supply,
  dim_config = dim_config_4235,
  filter_data = filter_4235,
  transform_data = transform_4235,
  calculate_regional = maintain_regional # keep source LAC data from OLADE
)

# ---- indicator 5860 — proven reserves, by energy product ----

dim_config_5860 <- tibble(
  data_col = c("Country", "Years", "Type"),
  dim_id = c("208", "29117", "44966"),
  pub_col = c("208_name", "29117_name", "44966_name")
)

filter_5860 <- function(data) {
  data %>%
    # Keep proven reserves only (OLADE also reports probable and possible reserves)
    filter(Category == "Proven") %>%
    # EXCLUSION: natural gas liquids (NGL) are left out of Petroleum. In OLADE's reserves series, oil
    # reserves cover crude oil only and NGL are reported as a separate source (Manual de Estadísticas
    # Energéticas, section 4.1.1), whose series is discontinuous (1984-2019). Note: in OLADE's energy
    # balance series (e.g. indicator 5672), "Oil" does include NGL. Mention this in the indicator metadata.
    filter(Source %in% c("Oil", "Natural gas", "Coal")) %>%
    # Map OLADE sources to CEPALSTAT energy products (dimension 44966) with the crosswalk:
    # Oil -> Petroleum, Natural gas -> Natural gas, Coal -> Coal
    left_join(energy_product_labels %>% select(olade_label, Type = dim_label_en),
              by = c("Source" = "olade_label"))
}

transform_5860 <- function(data) {
  # Stop if a source didn't match a label in the crosswalk (Data/Tables/energy_type_dim_crosswalk.xlsx)
  assert_that(!anyNA(data$Type),
              msg = "A reserves source has no CEPALSTAT label in energy_product_labels. Check the crosswalk.")

  # Stop if OLADE changes the units it reports, since the conversion below depends on them
  expected_units <- c("Petroleum" = "10^6 bbl", "Natural gas" = "10^9 m3", "Coal" = "10^6 t")
  unexpected_units <- data %>% filter(Unit != expected_units[Type]) %>% distinct(Type, Unit)
  assert_that(nrow(unexpected_units) == 0,
              msg = glue("Unexpected units in the reserves data: ",
                         "{paste(unexpected_units$Type, unexpected_units$Unit, sep = ' in ', collapse = '; ')}. ",
                         "Update the conversion in transform_5860()."))

  # CONVERSION: OLADE's country-specific factors (Table 38 of OLADE's manual; see config.R), in barrels
  # of oil equivalent (bep) per barrel, per 1,000 m3 and per tonne. Countries not listed use the default.
  factors <- olade_bep_factors %>%
    pivot_longer(cols = -Country, names_to = "Type", values_to = "bep_per_unit")
  default_factors <- factors %>%
    filter(Country == "default") %>%
    select(Type, default_bep = bep_per_unit)

  data %>%
    # Sum proven reserves by country, year and product: offshore + inland for oil and gas, and all coal
    # types for coal (OLADE uses one coal factor per country, so coal types can be summed in tonnes)
    group_by(Country, Years, Type) %>%
    summarize(value = sum_or_na(value), .groups = "drop") %>%
    # Convert to terajoules. The reported units (millions of barrels, billions of m3, millions of tonnes)
    # are each 10^6 times the unit of the factors (barrel, 1,000 m3, tonne)
    left_join(factors, by = c("Country", "Type")) %>%
    left_join(default_factors, by = "Type") %>%
    mutate(
      bep_per_unit = coalesce(bep_per_unit, default_bep),
      value = value * 1e6 * bep_per_unit / olade_bep_per_tj
    ) %>%
    select(Country, Years, Type, value) %>%
    filter(!is.na(value))
}

spec_5860 <- indicator_spec(
  indicator_id = 5860,
  data = data_reserves,
  dim_config = dim_config_5860,
  filter_data = filter_5860,
  transform_data = transform_5860,
  # OLADE's regional total is in physical units and countries use different conversion factors,
  # so the LAC total is recalculated as the sum of the converted country values
  calculate_regional = calculate_regional_sum,
  define_source = define_source_olade_w_cepal_calcs, # conversion to terajoules is calculated by ECLAC
  new_indicator = TRUE
)
