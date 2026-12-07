library(tidyverse)
library(magrittr)
library(readxl)
library(httr2)
library(jsonlite)
library(glue)
library(writexl)
library(here)
library(assertthat)
library(CepalStatR)

# This script processes OLADE energy indicators using the automated process_indicator() function

input_path <- here("Data/Raw/olade")
output_path <- here("Data/Raw/olade")

# create the folder if it doesn't exist (Data/Raw is not tracked by git)
dir.create(input_path, recursive = TRUE, showWarnings = FALSE)

# stop with instructions if any raw OLADE file hasn't been downloaded yet
olade_raw_files <- c("energy_production_raw.xlsx", "energy_import_raw.xlsx", "energy_export_raw.xlsx",
                     "energy_supply_raw.xlsx", "energy_consumption_raw.xlsx", "energy_consumption_sector_raw.xlsx",
                     "electricity_losses_raw.xlsx", "electricity_infra_raw.xlsx", "electricity_generation_raw.xlsx",
                     "reserves_coal_raw.xlsx", "reserves_hydrocarbon_raw.xlsx")
missing_files <- olade_raw_files[!file.exists(file.path(input_path, olade_raw_files))]
if (length(missing_files) > 0) {
  stop(glue(
    "❌ Missing raw data for OLADE: {paste(missing_files, collapse = ', ')}\n",
    "   Expected folder: {input_path}\n",
    "   Download the files manually following the steps in Scripts/instructions_olade.qmd, then re-run this script."
  ), call. = FALSE)
}

# read in ISO with cepalstat ids
iso <- read_xlsx(here("Data/Tables/iso_codes.xlsx"))

iso %<>%
  filter(ECLACa == "Y") %>%
  select(cepalstat, name, std_name)

# ---- cleaning functions ----

# Generic cleaning function for files with countries as rows
clean_olade_standard <- function(input_file, output_file) {

  # Read data
  data <- read_excel(paste0(input_path, "/", input_file), col_names = FALSE)
  
  # Extract and apply column headers from row 3; rename first column to "Country"
  header_row <- unlist(data[3, ], use.names = FALSE) %>% str_trim()
  header_row[1] <- "Country"
  
    # Remove header and unit rows, then apply column names
  data <- data[-c(3,4), ]
  colnames(data) <- header_row
  
  # Extract year from rows where Country field contains a 4-digit year,
  # fill downward to tag each country block, then remove those year header rows
  data %<>%
    mutate(Years = str_extract(Country, "\\b\\d{4}$")) %>%
    fill(Years, .direction = "down") %>%
    select(Country, Years, everything()) %>%
    filter(!str_detect(Country, "\\b\\d{4}$"), Country != "Supply and demand series")
  
  # Standardize country names against ISO reference table
  data %<>%
    left_join(iso %>% select(name, std_name), by = c("Country" = "name")) %>%
    mutate(Country = coalesce(std_name, Country)) %>%
    select(-std_name)
  
  # Check which countries don't match to ISO (uncomment to diagnose)
  # data %>%
  #   filter(!Country %in% iso$name) %>%
  #   distinct(Country) %>%
  #   print()
  
  # Filter to LAC countries, excluding regional aggregates
  data %<>%
    filter(Country %in% iso$name, !Country %in% c("Central America", "South America", "Caribbean"))
  
  # Pivot to long format and drop rows with no reported value
  data %<>%
    pivot_longer(cols = -c(Country, Years), names_to = "Type", values_to = "value") %>%
    mutate(value = as.numeric(value), Years = as.numeric(Years)) %>%
    filter(!is.na(value))
  
  # Export
  write.csv(data, file = file.path(output_path, output_file), row.names = FALSE)
  message(glue("✓ Exported {output_file}"))
  return(data)
}


# ---- total energy production ----

production <- clean_olade_standard("energy_production_raw.xlsx", "energy_production_clean.csv")

# ---- energy imports ----

imports <- clean_olade_standard("energy_import_raw.xlsx", "energy_import_clean.csv")

# ---- energy exports ----

exports <- clean_olade_standard("energy_export_raw.xlsx", "energy_export_clean.csv")

# ---- total energy supply ----

supply <- clean_olade_standard("energy_supply_raw.xlsx", "energy_supply_clean.csv")

# ---- total final consumption ----

consumption <- clean_olade_standard("energy_consumption_raw.xlsx", "energy_consumption_clean.csv")

# ---- final consumption by sector ----

consumption_sector <- clean_olade_standard("energy_consumption_sector_raw.xlsx", "energy_consumption_sector_clean.csv")

# ---- electricity losses ----

losses <- clean_olade_standard("electricity_losses_raw.xlsx", "electricity_losses_clean.csv")

# ---- electricity infrastructure and generation ----
# These need a separate cleaning function because the rows are energy types, columns are countries, and tabs are years

# Cleaning function for OLADE files structured with energy types as rows and
# countries as columns, with one tab per year (e.g., installed capacity, generation).
# Iterates over all tabs, reshapes each to the standard country-as-row format,
# stacks into a single long data frame, and passes through the generic cleaner.
# keep_types: the energy type labels (rows) to keep; all other rows (subtotals, notes) are dropped.
clean_olade_by_year_tab <- function(input_file, output_file, keep_types) {
  
  file_path <- paste0(input_path, "/", input_file)
  sheet_names <- excel_sheets(file_path)
  
  # --- Step 1: Read and reshape each tab, then stack into one data frame -----
  
  combined <- map(sheet_names, function(sheet) {
    
    raw <- read_excel(file_path, sheet = sheet, col_names = FALSE)
    
    # Row 2 contains year metadata (e.g., "1991 - Electricity - Installed capacity")
    year <- str_extract(raw[[1]][2], "\\b\\d{4}\\b")
    
    # Row 3 is the header: "Description", "Unit", then country names
    # Rows 4 onward are energy type data rows
    headers <- unlist(raw[3, ], use.names = FALSE) %>% str_trim()
    data <- raw[4:nrow(raw), ]
    colnames(data) <- headers
    
    # Keep only the requested energy types; this drops footnotes, blanks and the source row
    data %<>% 
      filter(str_trim(Description) %in% keep_types)
    
    # Trim leading whitespace from energy type labels (some are indented in source)
    data %<>% mutate(Description = str_trim(Description))
    
    # Drop the Unit column — unit metadata is tracked in indicator_metadata.xlsx
    data %<>% select(-Unit)
    
    # Transpose: pivot so countries become rows and energy types become columns,
    # matching the country-as-row layout expected by clean_olade_standard()
    data %<>%
      pivot_longer(cols = -Description, names_to = "Country", values_to = "value") %>%
      pivot_wider(names_from = Description, values_from = value)
    
    # Prepend a year header row in the format clean_olade_standard() expects:
    # a row where the Country field holds the 4-digit year, signaling a year block
    year_row <- tibble(Country = year) %>%
      bind_cols(tibble(!!!setNames(
        rep(list(NA_character_), ncol(data) - 1),
        colnames(data)[-1]
      )))
    
    bind_rows(year_row, data)
    
  }) %>% bind_rows()
  
  # --- Step 2: Write to a temp file in the expected structure -----------------
  
  # clean_olade_standard() reads column names from row 3 of the raw Excel file
  # and drops row 4 (the unit row in the standard files).
  # write_xlsx() always writes the data frame header as row 1, so we embed the
  # column names as an explicit data row and suppress the automatic header,
  # placing rows 1-2 as placeholders, the column names in row 3 and a placeholder
  # unit row in row 4 (without it, the first year's marker row would be dropped).
  header_row <- tibble(!!!setNames(
    as.list(colnames(combined)),
    colnames(combined)
  ))
  
  dummy_row <- tibble(!!!setNames(
    rep(list("_"), ncol(combined)),
    colnames(combined)
  ))
  
  combined_padded <- bind_rows(dummy_row, dummy_row, header_row, dummy_row, combined)
  
  temp_name <- paste0("_temp_", tools::file_path_sans_ext(output_file), ".xlsx")
  temp_file <- file.path(input_path, temp_name)
  write_xlsx(combined_padded, path = temp_file, col_names = FALSE)
  
  # --- Step 3: Pass through the generic cleaner, then remove the temp file ---
  
  result <- clean_olade_standard(
    input_file = temp_name,
    output_file = output_file
  )
  
  on.exit(file.remove(temp_file), add = TRUE)
  
  return(result)
}

# Installed capacity: renewable sources are broken out by technology
infra <- clean_olade_by_year_tab(
  "electricity_infra_raw.xlsx", "electricity_infra_clean.csv",
  keep_types = c("Nuclear", "Non-renewable thermal (combustion)", "Renewable thermal (combustion)",
                 "Hydro", "Geothermal", "Wind", "Solar")
)

# Generation: OLADE reports renewable sources (no combustion) as a single category
generation <- clean_olade_by_year_tab(
  "electricity_generation_raw.xlsx", "electricity_generation_clean.csv",
  keep_types = c("Nuclear", "Non-renewable thermal (combustion)", "Renewable thermal (combustion)",
                 "Renewable sources (no combustion)")
)

# ---- proven reserves (coal and hydrocarbons) ----
# These need a separate cleaning function: each tab is one year and holds several blocks, one per
# reserve category (coal file) or per energy source (hydrocarbon file). Each block starts with a title
# row (e.g., "1999 - Proven 10^6 t" or "2024 - Oil 10^6 bbl"), followed by a header row, a unit row
# (hydrocarbon file only) and one row per country.
# Values are kept in their original units here; process_olade.R converts them to terajoules.

# Reads every block in every tab of one reserves file into a long data frame with the columns:
# Country, column (the header of the value's column), value, Years, block (the title without the
# year and unit, e.g. "Oil" or "Proven") and Unit (e.g. "10^6 bbl")
read_olade_reserve_blocks <- function(input_file) {

  file_path <- file.path(input_path, input_file)

  data <- map(excel_sheets(file_path), function(sheet) {

    # Read every cell as text; values are converted to numbers at the end
    raw <- read_excel(file_path, sheet = sheet, col_names = FALSE, col_types = "text")
    first_col <- raw[[1]]

    # Title rows start with a 4-digit year followed by " - "
    title_rows <- which(str_detect(first_col, "^\\d{4} - "))

    map(title_rows, function(t) {
      title <- first_col[t]

      # The header row follows the title; its first cell (above the country names) is empty
      headers <- unlist(raw[t + 1, ], use.names = FALSE) %>% str_trim()
      headers[1] <- "Country"

      # Country rows start after the unit row, if there is one (its first cell is empty),
      # and end at the next empty row
      start <- if (is.na(first_col[t + 2])) t + 3 else t + 2
      next_blank <- which(is.na(first_col) & seq_along(first_col) > start)[1]
      end <- if (is.na(next_blank)) nrow(raw) else next_blank - 1

      # Keep only the columns this block uses (other blocks in the tab may be wider)
      block <- raw[start:end, !is.na(headers)]
      colnames(block) <- headers[!is.na(headers)]

      block %>%
        pivot_longer(cols = -Country, names_to = "column", values_to = "value") %>%
        mutate(
          Years = as.numeric(str_extract(title, "^\\d{4}")),
          # e.g. "2024 - Natural gas 10⁹ m³" -> block "Natural gas", Unit "10⁹ m³"
          block = title %>% str_remove("^\\d{4} - ") %>% str_remove(" 10\\S*\\s.*$"),
          Unit = title %>% str_remove("^\\d{4} - ") %>% str_extract("10\\S*\\s.*$")
        )
    }) %>% bind_rows()

  }) %>% bind_rows()

  data %>%
    # Write units without superscripts (e.g. "10⁹ m³" -> "10^9 m3") so the CSV is plain text
    mutate(Unit = str_replace_all(Unit, c("⁶" = "^6", "⁹" = "^9", "³" = "3"))) %>%
    mutate(value = as.numeric(value)) %>%
    filter(!is.na(value))
}

# Combines the coal and hydrocarbon reserve files into one long data frame with the columns:
# Country, Years, Source (Coal, Oil, Natural gas, Natural gas liquids), Category (Proven, Probable,
# Possible), Location (Offshore or Inland; hydrocarbons only), Subtype (coal type; coal only), Unit, value
clean_olade_reserves <- function(coal_file, hydrocarbon_file, output_file) {

  # Coal: each block is a reserve category ("Proven", "Probables", "Possibles");
  # the columns are coal types (e.g., "Coal/Lignite")
  coal <- read_olade_reserve_blocks(coal_file) %>%
    mutate(
      Source = "Coal",
      Category = block,
      Location = NA_character_,
      Subtype = str_remove(column, "^Coal/")
    )

  # Hydrocarbons: each block is an energy source ("Oil", "Natural gas", "Natural gas liquids");
  # the columns combine the reserve category and location (e.g., "Proven offshore", "Inland proven")
  hydrocarbon <- read_olade_reserve_blocks(hydrocarbon_file) %>%
    mutate(
      Source = block,
      Category = str_extract(column, regex("proven|probables|possibles", ignore_case = TRUE)),
      Location = str_extract(column, regex("offshore|inland", ignore_case = TRUE)) %>% str_to_sentence(),
      Subtype = NA_character_
    )

  # Stop if OLADE adds a column that doesn't follow the expected category/location pattern
  assert_that(!anyNA(hydrocarbon$Category), !anyNA(hydrocarbon$Location),
              msg = "Unexpected column in the hydrocarbon reserves file. Check the column headers.")

  data <- bind_rows(coal, hydrocarbon) %>%
    # Use the same singular labels in both files: "Proven", "Probable", "Possible"
    mutate(Category = Category %>% str_to_sentence() %>% str_remove("s$"))

  # Standardize country names against ISO reference table
  data %<>%
    left_join(iso %>% select(name, std_name), by = c("Country" = "name")) %>%
    mutate(Country = coalesce(std_name, Country)) %>%
    select(-std_name)

  # Filter to LAC countries, excluding subregional aggregates (OLADE's regional total is kept for reference)
  data %<>%
    filter(Country %in% iso$name, !Country %in% c("Central America", "South America", "Caribbean"))

  data %<>%
    select(Country, Years, Source, Category, Location, Subtype, Unit, value) %>%
    arrange(Source, Category, Country, Years)

  # Export
  write.csv(data, file = file.path(output_path, output_file), row.names = FALSE)
  message(glue("✓ Exported {output_file}"))
  return(data)
}

reserves <- clean_olade_reserves("reserves_coal_raw.xlsx", "reserves_hydrocarbon_raw.xlsx", "reserves_clean.csv")
