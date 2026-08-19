/* Adapted from Minute_Level/MinuteAdj.sas
   Original chains four WRDS-backed libnames together:
     libname scratch '/scratch/wustl/spring_research';
     libname crsp '/wrds/crsp/sasdata/a_stock';
   Here scratch.combined_minutereturns, crsp.dsenames, crsp.dse and
   crsp.dsedelist are replaced with small inline mock datasets carrying
   the columns the script actually reads (sym_root/date/time_m/price/iret,
   ticker/permno, dclrdt/rcrddt/divamt/facpr, permno/dlstdt), so the
   split/dividend price adjustment, the log-return recompute, the
   delisting-date masking, and the overnight-return derivation all run
   with the author's own logic untouched. */

/* Step 1: Mock stand-in for scratch.combined_minutereturns */
data combined_minutereturns;
  length sym_root $8;
  informat date date9. time_m time20.;
  format date date9. time_m time20.;
  input sym_root $ date time_m price iret;
  datalines;
AAPL 01APR2014 9:31:00 100.00 .
AAPL 01APR2014 9:32:00 100.50 0.00499
AAPL 01APR2014 9:33:00 101.00 0.00497
AAPL 02APR2014 9:31:00 102.00 .
AAPL 02APR2014 9:32:00 102.40 0.00392
IBM  01APR2014 9:31:00 50.00 .
IBM  01APR2014 9:32:00 50.20 0.00399
IBM  02APR2014 9:31:00 49.80 .
IBM  02APR2014 9:32:00 50.10 0.00601
;
run;

/* Mock stand-in for crsp.dsenames (rename=(ticker=sym_root)) */
data dsenames;
  length ticker $8 trdstat $1 primexch $1;
  informat permno 8.;
  input permno ticker $ trdstat $ primexch $;
  datalines;
10001 AAPL A Q
10002 IBM A N
;
run;

/* Mock stand-in for crsp.dse (dividend events) */
data dse;
  informat permno 8. dclrdt date9. rcrddt date9. divamt 8.4 facpr 8.4;
  format dclrdt date9. rcrddt date9.;
  input permno dclrdt rcrddt divamt facpr;
  datalines;
10001 20MAR2014 02APR2014 0.50 .
10002 20MAR2014 03APR2014 . 0.10
;
run;

/* Mock stand-in for crsp.dsedelist */
data dsedelist;
  informat permno 8. dlstdt date9.;
  format dlstdt date9.;
  input permno dlstdt;
  datalines;
10001 31DEC2014
10002 02APR2014
;
run;

/* Step 1: Sort datasets */
proc sort data=combined_minutereturns;
  by sym_root date;
run;

/* Step 2: Merge with dsenames to obtain permno */
data minutereturns_with_permno;
    merge combined_minutereturns (in=a)
          dsenames (rename=(ticker=sym_root));
    by sym_root;

    if a;
run;

/* Step 3: Sort combined_minutereturns_with_permno dataset */
proc sort data=minutereturns_with_permno;
    by permno date;
run;

/* Step 4: Merge datasets */
data temp_merged_data;
    merge minutereturns_with_permno (in=a)
          dse (rename=(dclrdt=dividend_date rcrddt=record_date) where=(divamt ne .));
    by permno date;

    if a;

    /* Initialize adj_price and adj_iret */
    adj_price = price;
    adj_iret = iret; /* Initialize iret as missing */

    /* Calculate adjustment factor for splits */
    if not missing(facpr) then adjust_factor = 1 / facpr;
    else adjust_factor = 1;

    /* Determine ex-dividend date (one day before record date) */
    ex_dividend_date = record_date - 1;

    /* Adjust price for splits and dividends */
    if date = ex_dividend_date then adj_price = price - divamt; /* Adjust for dividend */
    else adj_price = price; /* No dividend adjustment */

    /* Apply split adjustment */
    adj_price = adj_price * adjust_factor;

    /* Calculate minute return adjusted for splits and dividends */
    lag_price = lag(price);
    if lag_price ne . then adj_iret = log(adj_price / lag_price);
    else adj_iret = adj_iret; /* handle missing values */

    drop adjust_factor lag_price ex_dividend_date;

    /* Filter for trdstat = 'A' and primexch in ("N", "A", "Q") */
    if trdstat = 'A' and primexch in ('N', 'A', 'Q');
run;

/* Step 4b: Merge with dsedelist to get delisting date */
data adjusted_minute_panel;
    merge temp_merged_data (in=a)
          dsedelist (keep=permno dlstdt);
    by permno;

    if a;

    /* Adjust returns for delisting */
    if date = dlstdt then adj_iret = .; /* Set return to missing on delisting date */

    drop adjust_factor lag_price ex_dividend_date;
run;

/* Step 5: Sort merged dataset if not already sorted */
proc sort data=adjusted_minute_panel;
  by sym_root date TIME_M;
run;

/*Optional*/
/* Step 6: Report summary statistics using proc means */
proc means data=adjusted_minute_panel;
  var adj_iret;
  output out=summary_iret_all mean=mean_value min=min_value max=max_value std=std_value;
run;

proc means data=adjusted_minute_panel noprint;
  by sym_root;
  var adj_iret;
  output out=summary_iret_ticker mean=mean_value min=min_value max=max_value std=std_value /autoname;
run;

proc print data=summary_iret_ticker;
run;

/* Add overnight return observations */

/* Step 1: Ensure adjusted_minute_panel is sorted */
proc sort data=adjusted_minute_panel;
    by sym_root date time_m;
run;

/* Step 2: Calculate Overnight Returns */
data overnight_returns;
    set adjusted_minute_panel;
    by sym_root date time_m;

    /* Lagged price and date */
    lag_price = lag(price);
    lag_date = lag(date);

    /* Calculate overnight return */
    if first.ticker then do;
        /* Reset values at the start of each ticker */
        lag_price = .;
        lag_date = .;
    end;

    if lag_price ne . and lag_date = intnx('day', date, -1) then do;
        /* Calculate overnight return */
        overnight_return = price - lag_price;
        output;
    end;

    drop lag_price lag_date;
run;

/* Step 3: Report summary statistics using proc means */
proc means data=overnight_returns mean min max std;
    by sym_root;
    var overnight_return;
    output out=summary_overnight(drop=_type_ _freq_) mean=mean_value min=min_value max=max_value std=std_value;
run;

proc print data=summary_overnight;
run;
