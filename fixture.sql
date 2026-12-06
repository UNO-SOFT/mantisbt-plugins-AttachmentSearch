-- Only for a fresh, disposable PostgreSQL test database.
CREATE TABLE mantis_project_table (id integer primary key);
CREATE TABLE mantis_bug_text_table(id integer primary key,description text, steps_to_reproduce text, additional_information text);
CREATE TABLE mantis_bug_table(id integer primary key, project_id integer,summary text,date_submitted integer,bug_text_id integer,view_state integer DEFAULT 10,reporter_id integer DEFAULT 1);
CREATE TABLE mantis_bugnote_text_table(id integer primary key,note text);
CREATE TABLE mantis_bugnote_table(id integer primary key,bug_id integer,bugnote_text_id integer,date_submitted integer,view_state integer DEFAULT 10,reporter_id integer DEFAULT 1);
CREATE TABLE mantis_bug_file_table(id integer primary key,bug_id integer, filename text,folder text,diskfile text,
	file_type text,date_added integer,filesize integer,content bytea,user_id integer,bugnote_id integer);
INSERT INTO mantis_project_table VALUES(1);
INSERT INTO mantis_bug_text_table VALUES(5,'Utolsó határnap',NULL,NULL);
INSERT INTO mantis_bug_table VALUES(7,1,'Határidő',0,5);
INSERT INTO mantis_bugnote_text_table VALUES(11,'Közterület felvétele');
INSERT INTO mantis_bugnote_table VALUES(13,7,11,0);
