/* Adapted from Minute_Level/ProgramMinuteLevelReturn.sas (the %dailytaq macro)
   Original pulls a day's NBBO quotes and trades from WRDS TAQ via
   wildcard member-list SETs against env-var-driven libnames:
     libname nbbo '/wrds/nyse/sasdata/taqms/nbbo';
     set nbbo.nbbom_&dateprefix:;
     libname ct '/wrds/nyse/sasdata/taqms/ct';
     set ct.ctm_&dateprefix:;
   and reads %sysget(DATEPREFIX) / %sysget(SUBSAMPLE) from the job
   environment (Grid Engine, see dailytaqjob.sh / qdailytaq.sh in this
   repo). Here the two source tables are small inline mock NBBO quote
   and trade datasets with the same columns the macro reads, and the
   date-prefixed member wildcard collapses to that single mock day, so
   the macro's own quote-condition filtering, spread/midpoint calc,
   minute-level trade aggregation, and the log-return merge all run
   with the author's own logic untouched. %sysget is replaced with a
   plain %let so the macro doesn't depend on job-scheduler env vars. */

/* Step 1: Mock stand-ins for nbbo.nbbom_&dateprefix and ct.ctm_&dateprefix */
data DailyNBBO;
  length sym_root $8 sym_suffix $4 Qu_Cond $1 Qu_Cancel $1;
  informat date date9. time_m time20.9;
  format date date9. time_m TIME20.9;
  input sym_root $ sym_suffix $ date time_m Qu_Cond $ Qu_Cancel $
        Best_Bid Best_Bidsiz Best_Ask Best_Asksiz Best_Bidex $ Best_Askex $ Qu_SeqNum;
  datalines;
AAPL  . 01APR2014 9:30:15.000000000 A N 99.90 12 100.10 10 P P 1
AAPL  . 01APR2014 9:30:45.000000000 A N 100.00 14 100.20 11 P P 2
AAPL  . 01APR2014 9:31:20.000000000 A N 100.10 9  100.30 13 P P 3
AAPL  . 01APR2014 9:32:05.000000000 A N 100.40 8  100.60 12 P P 4
IBM   . 01APR2014 9:30:10.000000000 A N 49.90  20 50.10  18 P P 5
IBM   . 01APR2014 9:31:00.000000000 A N 50.00  22 50.20  17 P P 6
;
run;

/* sym_suffix read as "." above is a missing-char placeholder; blank it
   out so the "select common stocks only" filter below (sym_suffix = '')
   behaves exactly as it does against the real WRDS TAQ feed. */
data DailyNBBO;
  set DailyNBBO;
  if sym_suffix = '.' then sym_suffix = '';
run;

/* trade timestamps intentionally coincide with a subset of the NBBO
   quote timestamps above, since MinuteReturns_raw below merges NBBO2_processed
   with trade2 by exact sym_root/date/time_m -- this mirrors how a real
   TAQ trade can land in the same reported second as an NBBO quote. */
data DailyTrade_raw;
  length sym_root $8 sym_suffix $4;
  informat date date9. time_m time20.9;
  format date date9. time_m TIME20.9;
  input sym_root $ sym_suffix $ date time_m price volume;
  datalines;
AAPL  . 01APR2014 9:30:15.000000000 100.00 200
AAPL  . 01APR2014 9:30:45.000000000 100.20 150
AAPL  . 01APR2014 9:31:20.000000000 100.50 300
AAPL  . 01APR2014 9:32:05.000000000 100.55 120
IBM   . 01APR2014 9:30:10.000000000 50.00 100
IBM   . 01APR2014 9:31:00.000000000 50.10 250
;
run;

data DailyTrade_raw;
  set DailyTrade_raw;
  if sym_suffix = '.' then sym_suffix = '';
run;

%macro dailytaq;
    /* Load parameters (env-var sysget swapped for a plain %let for this bundle) */
    %let dateprefix = 20140401;
    %let subsample = TEST;
    %let interval_minutes = 1; /* Define the interval in minutes */

    /* Define fixed parameters */
    %let start_time = '9:30:00't;
    %let end_time = '16:00:00't;

    /* Conditional setup of whereclause, no specific filters right now */
    %if %upcase(&subsample) = TEST %then %do;
        %let whereclause = 1=1;
    %end;
    %else %do;
        %let whereclause = 1;
    %end;

    /* Print or log the parameters for verification */
    %put DATEPREFIX: &dateprefix;
    %put SUBSAMPLE: &subsample;
    %put WHERECLAUSE: &whereclause;

    /* Retrieve NBBO data */
    data DailyNBBO2;
        set DailyNBBO;
        where &whereclause
            and sym_suffix = '' /* Select common stocks only */
            and ("09:00:00.000000000"t <= time_m <= &end_time);

        format date date9.;
        format time_m TIME20.9;
    run;

    /* Retrieve Trade data */
    data DailyTrade_raw2;
        set DailyTrade_raw;
        where &whereclause
            and sym_suffix = '' /* Select common stocks only */
            and ("09:30:00.000000000"t <= time_m <= &end_time);

        type = 'T';
        format date date9.;
        format time_m TIME20.9;
    run;

     /* Aggregate Trade data to minute level */
    data trade2(keep=date time_m sym_root price volume);
        set DailyTrade_raw2;
        by sym_root date time_m;

        /* Initialize variables */
        retain last_minute .;

        /* Output for every minute */
        if first.sym_root or first.date or time_m >= intnx('MINUTE', last_minute, &interval_minutes) then do;
            output;
            last_minute = time_m; /* Update last_minute to current time_m */
        end;
    run;


    /* Clean and prepare NBBO data */
    data NBBO2;
        set DailyNBBO2;
        where Qu_Cond in ('A','B','H','O','R','W') /* Filter quote conditions */
            and Qu_Cancel ne 'B' /* Exclude canceled quotes */
            and not (Best_Ask le 0 and Best_Bid le 0) /* Exclude both bid and ask being 0 or missing */
            and not (Best_Asksiz le 0 and Best_Bidsiz le 0) /* Exclude both bid and ask size being 0 or missing */
            and not (Best_Ask = . and Best_Bid = .) /* Exclude both bid and ask being missing */
            and not (Best_Asksiz = . and Best_Bidsiz = .); /* Exclude both bid and ask size being missing */

        /* Create spread and midpoint */
        Spread = Best_Ask - Best_Bid;
        Midpoint = (Best_Ask + Best_Bid) / 2;

        /* Convert bid/ask sizes from round lots to shares */
        Best_BidSizeShares = Best_BidSiz * 100;
        Best_AskSizeShares = Best_AskSiz * 100;

        keep date time_m sym_root Best_Bidex Best_Bid Best_BidSizeShares
             Best_Askex Best_Ask Best_AskSizeShares Qu_SeqNum Midpoint Spread;
    run;

    /* Sort NBBO2 by sym_root, date, and time_m */
    proc sort data=NBBO2;
        by sym_root date time_m;
    run;

    /* Process NBBO data to identify changes */
    data NBBO2_processed;
        set NBBO2;
        by sym_root date time_m;

        /* Calculate lagged Midpoint */
        lmid = lag(Midpoint);
        if first.sym_root or first.date then lmid = .;
        lm25 = lmid - 2.5;
        lp25 = lmid + 2.5;

        /* Adjust Bid and Ask based on Spread and thresholds */
        if Spread gt 5 then do;
            if Best_Bid lt lm25 then do;
                Best_Bid = .;
                Best_BidSizeShares = .;
            end;
            if Best_Ask gt lp25 then do;
                Best_Ask = .;
                Best_AskSizeShares = .;
            end;
        end;

        /* Keep only the latest record per minute */
        if last.time_m;

        keep date time_m sym_root Best_Bidex Best_Bid Best_BidSizeShares
             Best_Askex Best_Ask Best_AskSizeShares Qu_SeqNum;
    run;

    /* Sort NBBO2_processed by sym_root, date, and time_m */
    proc sort data=NBBO2_processed;
        by sym_root date time_m;
    run;

    /* Calculate Interval Returns */
    data MinuteReturns_raw;
        merge NBBO2_processed(in=a) trade2(in=b);
        by sym_root date time_m;

        if a and b; /* Only keep records present in both datasets */

        /* Calculate logarithmic return */
        if not missing(lag(price)) then do;
            iret = log(price / lag(price));
        end;
        else iret = .; /* Set iret to missing if lag(price) is missing */

        /* Retain last_time_m within each sym_root and date group */
        retain last_time_m;
        if first.sym_root or first.date then last_time_m = time_m;

        last_time_m = time_m; /* Update last_time_m to current time_m */

        keep sym_root date time_m price iret;
    run;

    /* Output the minute return panel */
    data MinuteReturns_&dateprefix;
        set MinuteReturns_raw;
    run;

%mend dailytaq;

%dailytaq;

proc print data=MinuteReturns_20140401;
run;
