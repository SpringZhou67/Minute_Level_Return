/* Adapted from Minute_Level/Daily_from_minute.sas
   Original reads scratch.adjusted_minute_panel from a WRDS scratch libname:
     libname scratch '/scratch/wustl/spring_research/';
   Here adjusted_minute_panel is a small inline mock dataset with the
   same columns the original KEEPs (sym_root date adj_iret), shaped
   like intraday log-returns for a couple of tickers across two days.
   The two-stage PROC MEANS (minute -> daily -> per-ticker summary)
   runs exactly as authored. */

/* Step 1: Mock stand-in for scratch.adjusted_minute_panel */
data adjusted_minute_panel;
  length sym_root $8;
  informat date date9.;
  format date date9.;
  input sym_root $ date adj_iret;
  datalines;
AAPL 01APR2014 0.00021
AAPL 01APR2014 -0.00013
AAPL 01APR2014 0.00042
AAPL 02APR2014 0.00011
AAPL 02APR2014 -0.00029
AAPL 02APR2014 0.00008
IBM  01APR2014 -0.00015
IBM  01APR2014 0.00033
IBM  01APR2014 -0.00007
IBM  02APR2014 0.00019
IBM  02APR2014 0.00002
IBM  02APR2014 -0.00041
;
run;

/* Step 2: Filter and Sort the input dataset (already shaped, still sort) */
data adjusted_minute_panel_filtered;
    set adjusted_minute_panel (keep=sym_root date adj_iret);
run;

proc sort data=adjusted_minute_panel_filtered;
    by sym_root date;
run;

/* Step 3: Calculate daily mean returns using PROC MEANS */
proc means data=adjusted_minute_panel_filtered noprint;
    by sym_root date;
    var adj_iret;
    output out=accum_minute(drop=_type_ _freq_) mean(adj_iret)=Daily_Return;
run;

/* Step 5: Further summary statistics */
proc means data=accum_minute noprint;
    by sym_root;
    var Daily_Return;
    output out=daily_from_minute(drop=_type_ _freq_)
           mean(Daily_Return)=Daily_Mean_Return
           std(Daily_Return)=Daily_Std_Return
           min(Daily_Return)=Daily_Min_Return
           max(Daily_Return)=Daily_Max_Return;
run;

proc print data=daily_from_minute;
run;
